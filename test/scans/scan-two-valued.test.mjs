import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'score', type: 'double', required: false },
    { id: 3, name: 'key', type: 'int', required: false },
    { id: 4, name: 'label', type: 'string', required: false },
  ],
};

const rows = [
  { id: 1, score: null, key: null, label: null },
  { id: 2, score: NaN, key: 2, label: 'beta' },
  { id: 3, score: 0, key: 3, label: 'alpha' },
  { id: 4, score: 1, key: null, label: 'alphabet' },
];
const compare = (op) => ({ op, column: 'score', value: 0 });
const not = (predicate) => ({ op: 'not', predicate });

for (const format of ['parquet', 'avro', 'orc']) {
  test(`${format} scans and counts use two-valued predicates`, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-predicate-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    for (const partitioned of [false, true]) {
      const partitionSpec = {
        'spec-id': 0,
        fields: partitioned
          ? [
              {
                'source-id': 2,
                'field-id': 1000,
                name: 'score',
                transform: 'identity',
              },
            ]
          : [],
      };
      let table = await LocalTable.create(
        join(dir, String(partitioned)),
        schema,
        { partitionSpec },
      );
      table = await table.append([rows[0]], { format });
      table = await table.append(rows.slice(1), { format });
      for (const [where, expected] of [
        [compare('neq'), [1, 2, 4]],
        [compare('gt'), [4]],
        [compare('gte'), [3, 4]],
        [not(compare('eq')), [1, 2, 4]],
        [not(compare('gte')), [1, 2]],
        [not({ op: 'in', column: 'score', values: [] }), [1, 2, 3, 4]],
        [not({ op: 'in', column: 'key', values: [2, 3] }), [1, 4]],
        [{ op: 'not-starts-with', column: 'label', value: 'alpha' }, [1, 2]],
      ]) {
        const result = await Array.fromAsync(
          table.scan({ columns: ['id'], where }),
        );
        assert.deepEqual(result.map(({ id }) => id).sort(), expected, where.op);
        assert.equal(await table.countRows({ where }), BigInt(expected.length));
      }
      await assert.rejects(
        table.countRows({ where: { op: 'eq', column: 'score', value: NaN } }),
        /Use is-nan/,
      );
    }
  });
}

for (const format of ['parquet', 'avro', 'orc']) {
  test(`${format} scans and counts promote int to float`, async (
    t,
  ) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-float-promotion-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const fields = [schema.fields[0], {
      id: 2, name: 'score', type: 'float', required: true,
    }];
    let table = await LocalTable.create(dir, { ...schema, fields });
    table = await table.append([{ id: 16777215, score: 16777216 }], { format });
    table = await table.append([{ id: 16777217, score: 16777216 }], { format });
    const id = { type: 'reference', name: 'id' };
    const score = { type: 'reference', name: 'score' };
    const literal = { type: 'literal', 'data-type': 'float', value: 16777216 };
    for (const where of [
      { op: 'eq', left: id, right: score },
      { op: 'eq', left: literal, right: id },
      { op: 'in', child: id, values: [literal] },
    ]) {
      const result = await Array.fromAsync(
        table.scan({ columns: ['id'], where }),
      );
      assert.deepEqual(result, [{ id: 16777217 }]);
      assert.equal(await table.countRows({ where }), 1n);
    }
  });
}
