import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';

const id = { id: 1, name: 'id', type: 'long', required: true };
const note = { id: 7, name: 'note', type: 'string', required: false };
const schema = (key, ...more) => ({
  'schema-id': 0,
  type: 'struct',
  fields: [
    id,
    {
      id: 2,
      name: 'values',
      required: false,
      type: {
        type: 'map',
        'key-id': 3,
        key,
        'value-id': 4,
        value: 'int',
        'value-required': true,
      },
    },
    ...more,
  ],
});

test(
  'accepts equivalent map key type spellings in v1 through v3 schema updates',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-map-key-evolution-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    for (const formatVersion of [1, 2, 3]) {
      await t.test(`format v${formatVersion}`, async () => {
        const source = schema('decimal(9,2)');
        let table = await LocalTable.create(
          join(root, String(formatVersion)),
          source,
          { formatVersion },
        );
        const row = { id: 1n, values: new Map([['12.34', 7]]) };
        table = await table.append([row]);
        assert.equal(table.schema.fields[1].type.key, 'decimal(9, 2)');
        await assert.rejects(
          table.updateSchema(schema('decimal(10,2)', note)),
          /Incompatible change for field values/,
        );
        table = await table.updateSchema({
          ...source,
          fields: [...source.fields, note],
        });
        assert.deepEqual(await Array.fromAsync(table.scan()), [
          { ...row, note: null },
        ]);
      });
    }
  },
);

test(
  'compares nested map keys by normalized type and field definitions',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-nested-map-key-evolution-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const original = {
      type: 'struct',
      fields: [
        { id: 5, name: 'amount', type: 'decimal(9, 2)', required: true },
        { id: 6, name: 'bytes', type: 'fixed[2]', required: true },
      ],
    };
    const equivalent = {
      type: 'struct',
      fields: [
        { name: 'amount', required: true, type: 'decimal(9,2)', id: 5 },
        { required: true, id: 6, type: 'fixed[ 2 ]', name: 'bytes' },
      ],
    };
    let table = await LocalTable.create(root, schema(original), {
      formatVersion: 3,
    });
    table = await table.append([
      {
        id: 1n,
        values: new Map([[{ amount: '12.34', bytes: Uint8Array.of(1, 2) }, 7]]),
      },
    ]);
    const changed = {
      ...equivalent,
      fields: [
        equivalent.fields[0],
        { ...equivalent.fields[1], type: 'fixed[3]' },
      ],
    };
    await assert.rejects(
      table.updateSchema(schema(changed, note)),
      /Incompatible change for field values/,
    );
    table = await table.updateSchema(schema(equivalent, note));
    const [row] = await Array.fromAsync(table.scan());
    const [[key, value]] = [...row.values];
    assert.equal(row.note, null);
    assert.equal(key.amount, '12.34');
    assert.deepEqual([...key.bytes], [1, 2]);
    assert.equal(value, 7);
  },
);
