import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { current, root, schema, values } from './snapshot-fixture.mjs';

const timestamp = (table) => BigInt(current(table)['timestamp-ms']) * 1000n;
const lineage = async (table, options) =>
  new Map((await Array.fromAsync(table.scan({ lineage: true, ...options })))
    .map((row) => [row.id, row]));

async function create(t, version, inline) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-timestamp-lineage-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return LocalTable.create(path, {
    ...schema,
    fields: [
      ...schema.fields, { id: 2, name: 'value', type: 'int', required: false },
    ],
  }, {
    formatVersion: version,
    properties: { 'commit.v4.root-inline-max-files': String(inline) },
  });
}

for (const inline of [0, 10]) {
  test(`preserves v4 timestamps with inline limit ${inline}`, async (t) => {
    let table = await create(t, 4, inline);
    table = await table.append(values([1, 2]));
    const first = timestamp(table);
    const firstId = current(table)['snapshot-id'];
    const [initial] = (await root(table)).files;
    assert.equal(initial.tracking.snapshotTimestamp, undefined);
    assert.equal((await lineage(table)).get(1)._last_updated_timestamp, first);

    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1 },
      { value: 1 },
      { columnFiles: true },
    );
    const updated = timestamp(table);
    const rows = await lineage(table);
    assert.equal(rows.get(1)._last_updated_timestamp, updated);
    assert.equal(rows.get(2)._last_updated_timestamp, first);
    assert.equal((await lineage(table, { snapshotId: firstId }))
      .get(1)._last_updated_timestamp, first);

    const [task] = await table.planFiles();
    table = await table.deletePositions([
      { path: task.file.path, position: 1n },
    ]);
    const afterDelete = await lineage(table);
    assert.equal(afterDelete.get(1)._last_updated_timestamp, updated);
    table = await table.compact({ selection: { rewriteAll: true } });
    const afterCompact = await lineage(table);
    assert.equal(afterCompact.get(1)._last_updated_timestamp, updated);
  });
}

test('assigns the parent timestamp when upgrading existing files', async (t) => {
  let table = await create(t, 3, 0);
  table = await table.append(values([1]));
  const parentTime = timestamp(table);
  table = await table.upgrade(4);
  table = await table.append(values([2]));
  const rows = await lineage(table);
  assert.equal(rows.get(1)._last_updated_timestamp, parentTime);
  assert.equal(rows.get(2)._last_updated_timestamp, timestamp(table));
});
