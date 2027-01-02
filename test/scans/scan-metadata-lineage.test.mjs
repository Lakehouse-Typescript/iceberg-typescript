import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from 'iceberg-typescript/table';

test(
  'projects and filters v3 metadata lineage by name and by reserved field ID',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-metadata-lineage-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append([{ id: 1 }, { id: 2 }]);
    const filtered = await Array.fromAsync(table.scan({
      columns: ['id', '_file'],
      lineage: true,
      filter: (row) => row._row_id === 0n,
    }));
    assert.deepEqual(filtered.map((row) => row.id), [1]);
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 2 },
      { id: 3 },
    );

    const options = {
      columns: ['id', '_row_id', '_last_updated_sequence_number'],
      where: {
        op: 'eq',
        left: { type: 'reference', id: 2147483539 },
        right: { type: 'literal', value: 2n },
      },
    };
    const expected = { id: 3, _row_id: 1n, _last_updated_sequence_number: 2n };
    assert.deepEqual(await Array.fromAsync(table.scan(options)), [expected]);
    assert.deepEqual(await Array.fromAsync(table.scanRowBatches(options)), [
      [expected],
    ]);
    assert.deepEqual(await Array.fromAsync(table.scanColumns(options)), [
      {
        rowCount: 1,
        columns: {
          id: [3],
          _row_id: [1n],
          _last_updated_sequence_number: [2n],
        },
      },
    ]);
    assert.equal(await table.countRows({ where: options.where }), 1n);
    assert.deepEqual(
      await Array.fromAsync(
        table.scanAppends({
          columns: ['id', '_row_id'],
          where: { op: 'eq', column: '_row_id', value: 1n },
        }),
      ),
      [{ id: 2, _row_id: 1n }],
    );
    const [batch] = await Array.fromAsync(
      scanArrow(table, {
        ...options,
        columns: ['_row_id', 'id'],
        lineage: true,
      }),
    );
    assert.deepEqual(
      batch.schema.fields.map((field) => field.name),
      ['_row_id', 'id', '_last_updated_sequence_number'],
    );
    assert.deepEqual(Array.from(batch.getChild('_row_id')), [1n]);
    assert.deepEqual(
      Array.from(batch.getChild('_last_updated_sequence_number')),
      [2n],
    );
  },
);

test('masked lineage inherits IDs from physical positions', async () => {
  const { lineageColumns } = await import(
    '../../dist/scan/metadata/lineage-columns.js'
  );
  const fields = [
    { id: 1, name: '_row_id' },
    { id: 2, name: '_last_updated_sequence_number' },
  ];
  const parts = [
    [[null, 900n, null], [null, 2n, null]],
    [[null], [null]],
  ];
  const columns = lineageColumns({
    names: fields.map((field) => field.name),
    rowCount: 6,
    takeNativeColumns: () => parts.shift(),
  }, fields, fields, 100n, 5n);
  const [ids, sequences] = columns.takeNativeColumns(5, false, {
    count: 2, mask: Uint8Array.of(1, 0, 0, 1, 0),
  });
  assert.deepEqual([...ids], [101n, 900n, 104n]);
  assert.deepEqual([...sequences], [5n, 2n, 5n]);
  assert.deepEqual([...columns.takeNativeColumns(1, false)[0]], [105n]);
});
