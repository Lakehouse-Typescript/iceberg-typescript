import assert from 'node:assert/strict';
import test from 'node:test';
import { create, current, ids, root, values } from './snapshot-fixture.mjs';

test('finalizes a v4 head with both legacy delete types and preserves history',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append(values([1, 2, 3]));
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 0n }]);
    table = await table.deleteEqual(['id'], [{ id: 2 }]);
    const previous = current(table);
    const historical = previous['snapshot-id'];
    table = await table.upgrade(4);

    const finalized = await table.finalizeV4Upgrade();
    assert.deepEqual(await ids(finalized), [3]);
    assert.deepEqual(await ids(finalized, { snapshotId: historical }), [3]);
    assert.equal(current(finalized).summary.operation, 'replace');
    assert.ok((await root(finalized)).files.every((entry) =>
      entry.manifestInfo?.formatVersion !== 0
    ));
    const [task] = await finalized.planFiles();
    assert.equal(task.file.path, file.path);
    assert.equal(task.file.firstRowId, 0n);
    assert.equal(task.file.deletionVector?.cardinality, 2n);
    assert.deepEqual(await Array.fromAsync(finalized.scan({ lineage: true })), [
      { id: 3, _row_id: 2n, _last_updated_sequence_number: 1n,
        _last_updated_timestamp: BigInt(previous['timestamp-ms']) * 1000n },
    ]);
    assert.equal(
      (await finalized.finalizeV4Upgrade()).metadataLocation,
      finalized.metadataLocation,
    );
  },
);

test('colocates inherited v3 vectors without changing the base file', async (t) => {
  let table = await create(t, 3);
  table = await table.append(values([1, 2]));
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 0n }]);
  const historical = current(table)['snapshot-id'];
  table = await table.upgrade(4);
  table = await table.finalizeV4Upgrade();
  const [task] = await table.planFiles();
  assert.equal(task.file.path, file.path);
  assert.equal(task.file.deletionVector?.cardinality, 1n);
  assert.deepEqual(await ids(table), [2]);
  assert.deepEqual(await ids(table, { snapshotId: historical }), [2]);
  assert.ok((await root(table)).files.every((entry) =>
    entry.manifestInfo?.formatVersion !== 0
  ));
});

test('migrates a position delete without an equality delete', async (t) => {
  let table = await create(t, 2);
  table = await table.append(values([1, 2]));
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 1n }]);
  table = await table.upgrade(4);
  table = await table.finalizeV4Upgrade();
  assert.deepEqual(await ids(table), [1]);
  assert.equal((await table.planFiles())[0].file.path, file.path);
});
