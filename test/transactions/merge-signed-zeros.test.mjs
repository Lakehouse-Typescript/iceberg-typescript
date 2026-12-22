import assert from 'node:assert/strict';
import { test } from 'node:test';
import { local } from './merge-fixture.mjs';

for (const type of ['float', 'double']) {
  for (const composite of [false, true]) {
    for (const broad of [false, true]) {
      const title = [
        `merges signed zeros for ${type}`,
        `composite=${composite}`,
        `range=${broad}`,
      ].join(', ');
      test(title, async (t) => {
        const schema = {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', type, required: true },
            { id: 2, name: 'group', type: 'string', required: true },
            { id: 3, name: 'label', type: 'string', required: true },
          ],
        };
        let table = await local(t, {}, schema);
        table = await table.append(
          [
            { id: -0, group: 'a', label: 'negative' },
            { id: 0, group: 'b', label: 'positive' },
          ],
          { format: 'avro' },
        );
        const keys = composite ? ['id', 'group'] : ['id'];
        const action = (_target, source) => ({
          action: 'update',
          values: { label: source.label },
        });
        const source = [{ id: 0, group: 'a', label: 'updated' }];
        if (broad) {
          for (let id = 1; id <= 33; id++) {
            source.push({ id, group: 'a', label: 'unused' });
          }
        }
        const before = await table.mergeInto(source, {
          keys,
          whenMatched: action,
          whenNotMatched: null,
        });
        const defaultRows = await Array.fromAsync(before.scan());
        assert.equal(
          defaultRows.find((row) => row.group === 'a').label,
          'negative',
        );
        table = await before.mergeInto(source, {
          keys,
          equalSignedZeros: true,
          whenMatched: action,
          whenNotMatched: null,
        });
        const result = await Array.fromAsync(table.scan());
        assert.equal(result.find((row) => row.group === 'a').label, 'updated');
        assert.equal(
          result.find((row) => row.group === 'b').label,
          composite ? 'positive' : 'updated',
        );
      });
    }
  }
}

test('signed zero source keys share MERGE cardinality when enabled', async (t) => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'double', required: true },
      { id: 2, name: 'value', type: 'int', required: true },
    ],
  };
  let table = await local(t, {}, schema);
  table = await table.append([{ id: -0, value: 1 }], { format: 'avro' });
  await assert.rejects(
    table.mergeInto(
      [
        { id: 0, value: 2 },
        { id: -0, value: 3 },
      ],
      { keys: ['id'], equalSignedZeros: true },
    ),
    /MERGE cardinality violation/u,
  );
  assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: -0, value: 1 }]);
});
