import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct', 'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'bucket', type: 'int', required: true },
    { id: 3, name: 'value', type: 'int', required: true },
  ],
};

for (const formatVersion of [2, 3, 4]) {
  test(`v${formatVersion} counts whole files, prefixes and gaps`, async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-delete-matches-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const table = await LocalTable.create(root, schema, {
      formatVersion,
      properties: { 'write.delete.mode': 'merge-on-read' },
    });
    const rows = [1, 1, 1, 1, 1, 0, 1, 0, 1].map((bucket, id) => ({
      id, bucket, value: id,
    }));
    const base = await table.append(rows, { maxRowsPerFile: 3 });
    assert.equal((await base.planFiles()).length, 3);
    const filtered = await base.deleteWhereWithCount({
      op: 'eq', column: 'bucket', value: 1,
    });
    assert.equal(filtered.rowsAffected, 7n);
    const survivors = await Array.fromAsync(filtered.table.scan());
    survivors.sort((a, b) => a.id - b.id);
    assert.deepEqual(survivors, [rows[5], rows[7]]);
    const cleared = await filtered.table.deleteWhereWithCount({
      op: 'gte', column: 'id', value: 0,
    });
    assert.equal(cleared.rowsAffected, 2n);
    assert.equal(await cleared.table.countRows(), 0n);
    const fresh = await cleared.table.append(rows);
    const removed = await fresh.deleteWhereWithCount({
      op: 'gte', column: 'id', value: 0,
    });
    assert.equal(removed.rowsAffected, 9n);
    assert.equal(await removed.table.countRows(), 0n);
    assert.equal(await base.countRows(), 9n);
  });
}

for (const formatVersion of [2, 3]) {
  test(`v${formatVersion} range deletes keep nulls and skip prior positions`,
    async (t) => {
      const root = await mkdtemp(join(tmpdir(), 'iceberg-range-delete-'));
      t.after(() => rm(root, { recursive: true, force: true }));
      const nullable = {
        ...schema,
        fields: schema.fields.map((field) =>
          field.name === 'value' ? { ...field, required: false } : field,
        ),
      };
      const created = await LocalTable.create(root, nullable, {
        formatVersion,
        properties: {
          'write.delete.mode': 'merge-on-read',
          'write.parquet.page-row-limit': '512',
          'write.metadata.metrics.default': 'none',
        },
      });
      const rows = Array.from({ length: 20_003 }, (_, id) => ({
        id, bucket: id % 3, value: id % 13 ? id % 97 - 48 : null,
      }));
      const base = await created.append(rows, { maxRowsPerFile: 10_000 });
      const prior = await base.deleteWhere({
        op: 'eq', column: 'bucket', value: 1,
      });
      const where = { op: 'and', predicates: [
        { op: 'gte', column: 'value', value: -12 },
        { op: 'lt', column: 'value', value: 7 },
      ] };
      const visible = rows.filter(({ bucket }) => bucket !== 1);
      const expected = visible.filter(({ value }) =>
        value === null || value < -12 || value >= 7,
      );
      const result = await prior.deleteWhereWithCount(where);
      const removed = visible.length - expected.length;
      assert.equal(result.rowsAffected, BigInt(removed));
      const reopened = await LocalTable.open(root);
      const actual = await Array.fromAsync(reopened.scan());
      assert.deepEqual(actual.sort((a, b) => a.id - b.id), expected);
      const repeated = await reopened.deleteWhereWithCount(where);
      assert.equal(repeated.rowsAffected, 0n);
    },
  );

  test(`v${formatVersion} preserves row positions`, async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-positioned-predicate-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    let table = await LocalTable.create(root, schema, {
      formatVersion,
      properties: {
        'write.delete.mode': 'merge-on-read',
        'write.update.mode': 'merge-on-read',
        'write.parquet.page-row-limit': '256',
        'write.parquet.row-group-size-bytes': '16384',
      },
    });
    const count = 20_000;
    const rows = Array.from({ length: count }, (_, id) => ({
      id, bucket: (id * 37) % 17, value: id,
    }));
    table = await table.append(rows);
    table = await table.deleteWhere({ op: 'eq', column: 'bucket', value: 3 });
    table = await table.updateWhere(
      { op: 'eq', column: 'bucket', value: 9 }, { value: -1 },
    );
    const actual = new Map();
    for await (const row of table.scan()) {
      assert.equal(actual.has(row.id), false);
      actual.set(row.id, row);
    }
    for (const row of rows) {
      let expected = row;
      if (row.bucket === 3) {
        expected = undefined;
      }
      if (row.bucket === 9) {
        expected = { ...row, value: -1 };
      }
      assert.deepEqual(actual.get(row.id), expected, `row ${row.id}`);
    }
    const refreshed = await table.refresh();
    let refreshedCount = 0;
    for await (const row of refreshed.scan()) {
      assert.deepEqual(row, actual.get(row.id));
      refreshedCount++;
    }
    assert.equal(refreshedCount, actual.size);
    const where = { op: 'eq', column: 'bucket', value: 9 };
    const fromHandle = await Array.fromAsync(table.scan({ where }));
    const fromRefresh = await Array.fromAsync(refreshed.scan({ where }));
    assert.deepEqual(fromHandle, fromRefresh);
    const expectedCount = rows.filter((row) => row.bucket === 9).length;
    assert.equal(fromHandle.length, expectedCount);
    assert.ok(fromHandle.every((row) => row.value === -1 && row.bucket === 9));
  });
}
