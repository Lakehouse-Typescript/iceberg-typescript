import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileTask } from '../scans/scan-task-fixture.mjs';
import { IcebergTable, stringifyIcebergJson } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { decodeMumblingBitmap } from '../../dist/deletes/mumbling-bitmap.js';
import { prepareSnapshotCommit } from '../../dist/write/snapshot/prepare.js';
import { decodeV4Manifest } from '../../dist/manifests/v4/codec.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import {
  create,
  current,
  ids,
  root,
  schema,
  values,
} from './snapshot-fixture.mjs';

for (const inline of [0, 1, 4]) {
  test(`reads an unknown identity partition with inline limit ${inline}`,
    async (t) => {
      const path = await mkdtemp(join(tmpdir(), 'iceberg-unknown-partition-'));
      t.after(() => rm(path, { recursive: true, force: true }));
      const source = { id: 2, name: 'value', type: 'unknown', required: false };
      const unknownSchema = { ...schema, fields: [...schema.fields, source] };
      let table = await LocalTable.create(path, unknownSchema, {
        formatVersion: 4,
        partitionSpec: {
          'spec-id': 0,
          fields: [{
            'source-id': 2,
            'field-id': 1000,
            name: 'part',
            transform: 'identity',
          }],
        },
        properties: { 'commit.v4.root-inline-max-files': String(inline) },
      });
      table = await table.append([{ id: 1 }]);
      const snapshotId = current(table)['snapshot-id'];
      assert.deepEqual(
        (await table.planFiles())[0].file.partition, { part: null },
      );
      assert.deepEqual(
        await Array.fromAsync(table.scan()), [{ id: 1, value: null }],
      );
      table = await table.updateSchema({
        ...schema,
        fields: [...schema.fields, { ...source, type: 'int' }],
      });
      table = await table.append([{ id: 2, value: 7 }]);
      assert.deepEqual(await ids(table), [1, 2]);
      assert.deepEqual(await ids(table, { snapshotId }), [1]);
      assert.deepEqual(await ids(table, {
        where: { op: 'eq', column: 'value', value: 7 },
      }), [2]);
      assert.deepEqual(
        (await table.planFiles()).map(({ file }) => file.partition.part).sort(),
        [7, null],
      );
      const head = current(table);
      table = await table.expireSnapshots({
        retainLast: 1, olderThan: head['timestamp-ms'],
      });
      assert.deepEqual(table.metadata.snapshots.map((s) => s['snapshot-id']), [
        head['snapshot-id'],
      ]);
      assert.deepEqual(await ids(await LocalTable.open(path)), [1, 2]);
    },
  );
}

async function assertCarriedDeletes(table, original, older, newer) {
  const tasks = await table.planFiles();
  for (const task of tasks.filter(
    ({ file }) => file.path === older || file.path === newer,
  )) {
    const old = original.find(({ file }) => file.path === task.file.path);
    assert.equal(task.dataSequenceNumber, old.dataSequenceNumber);
    assert.equal(task.fileSequenceNumber, old.fileSequenceNumber);
    assert.equal(task.file.firstRowId, old.file.firstRowId);
    assert.equal(task.file.deletionVector.cardinality, 2n);
    assert.equal(task.file.tightStats, false);
    assert.equal(
      task.deletes.find(({ file }) => file.format === 'PUFFIN').file
        .colocated,
      true,
    );
    assert.equal(
      task.deletes.filter(({ file }) => file.content === 1).length,
      1,
    );
  }
  assert.equal(
    tasks
      .find(({ file }) => file.path === older)
      .deletes.some(({ file }) => file.content === 2),
    true,
  );
}

test(
  'carries legacy position and equality deletes through v4 and updates colocated vectors',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append(values([1, 2, 3, 4, 5, 6]));
    const older = (await table.planFiles())[0].file.path;
    table = await table.deletePositions([{ path: older, position: 0n }]);
    table = await table.deleteEqual(['id'], values([2]));
    table = await table.upgrade(3);
    table = await table.append(values([10, 11, 12]));
    const newer = (await table.planFiles()).find(
      ({ file }) => file.path !== older,
    ).file.path;
    table = await table.deletePositions([{ path: newer, position: 0n }]);
    const v3 = current(table)['snapshot-id'];
    assert.deepEqual(await ids(table), [3, 4, 5, 6, 11, 12]);
    const original = await table.planFiles();

    table = await table.upgrade(4);
    table = await table.append(values([2, 20]));
    const v4Append = current(table)['snapshot-id'];
    assert.deepEqual(await ids(table), [2, 3, 4, 5, 6, 11, 12, 20]);
    let catalog = await root(table);
    assert.ok(
      catalog.files.some(
        (file) =>
          file.contentType === 3 && file.manifestInfo.formatVersion === 4,
      ),
    );
    assert.ok(
      catalog.files.some(
        (file) =>
          file.contentType === 4 && file.manifestInfo.formatVersion === 0,
      ),
    );
    assert.ok(
      catalog.files.every((file) => !file.location.startsWith('file:')),
    );
    const leaf = catalog.files.find(
      (file) => file.contentType === 3 && file.manifestInfo.formatVersion === 4,
    );
    const newFile = (
      await decodeV4Manifest(
        await localFileIO.read(table.metadata.location + '/' + leaf.location),
      )
    ).files[0];
    assert.equal(newFile.tightStats, true);
    assert.equal(newFile.contentStats.get(1).valueCount, 2n);
    assert.equal(newFile.contentStats.get(1).lowerBound, 2);
    assert.equal(newFile.contentStats.get(1).upperBound, 20);
    await assert.rejects(
      table.deleteEqual(['id'], values([20])),
      /prohibits writing new equality deletes/,
    );
    const before = table.metadata['next-row-id'];
    table = await table.deletePositions([
      { path: older, position: 2n },
      { path: newer, position: 1n },
    ]);
    const v4Delete = current(table)['snapshot-id'];
    assert.deepEqual(await ids(table), [2, 4, 5, 6, 12, 20]);
    assert.equal(table.metadata['next-row-id'], before);
    await assertCarriedDeletes(table, original, older, newer);
    catalog = await root(table);
    assert.equal(
      catalog.files.filter(
        (file) => file.contentType === 0 && file.tracking.status === 4,
      ).length,
      2,
    );
    assert.ok(
      catalog.files.some(
        (file) =>
          file.contentType === 4 &&
          file.manifestInfo.dv &&
          [...decodeMumblingBitmap(file.manifestInfo.dv).positions()].length >
            0,
      ),
    );

    table = await table.deletePositions([{ path: older, position: 3n }]);
    assert.deepEqual(await ids(table), [2, 5, 6, 12, 20]);
    assert.deepEqual(
      await ids(table, { snapshotId: v4Delete }),
      [2, 4, 5, 6, 12, 20],
    );
    assert.deepEqual(
      await ids(table, { snapshotId: v4Append }),
      [2, 3, 4, 5, 6, 11, 12, 20],
    );
    assert.deepEqual(
      await ids(table, { snapshotId: v3 }),
      [3, 4, 5, 6, 11, 12],
    );
    catalog = await root(table);
    const changed = catalog.files.filter(
      (file) => file.contentType === 0 && file.tracking.status >= 3,
    );
    assert.deepEqual(
      changed.map((file) => [
        file.tracking.status,
        file.deletionVector.cardinality,
      ]),
      [
        [4, 3n],
        [3, 2n],
      ],
    );
    assert.ok(
      changed.every(
        (file) =>
          file.tracking.firstRowId ===
          original.find(({ file }) => file.path === older).file.firstRowId,
      ),
    );
    const readOnly = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata),
      table.metadataLocation,
      {
        read: (path, signal) => localFileIO.read(path, signal),
      },
    );
    assert.deepEqual(await ids(readOnly), [2, 5, 6, 12, 20]);
  },
);

test(
  'commits v4 snapshots strictly after their branch parent timestamp',
  async (t) => {
    let table = await create(t, 4);
    table = await table.append(values([1]));
    const parent = { ...current(table), 'timestamp-ms': Date.now() + 100_000 };
    const { snapshot } = await prepareSnapshotCommit({
      io: localFileIO,
      table: table.metadata,
      parent,
      root: new URL('.', table.metadataLocation).href,
      content: { groups: [], removed: [], summary: { operation: 'replace' } },
      encryption: undefined,
    });
    assert.equal(snapshot['timestamp-ms'], parent['timestamp-ms'] + 1);
    assert.equal(snapshot['parent-snapshot-id'], parent['snapshot-id']);
  },
);

test(
  'commits Java preview v4 snapshots strictly after their branch parent',
  async (t) => {
    let table = await create(t, 4);
    table = await table.updateProperties({
      'write.v4.manifest-layout': 'java-1.12-preview',
    });
    table = await table.append(values([1]));
    const parent = { ...current(table), 'timestamp-ms': Date.now() + 100_000 };
    const { snapshot } = await prepareSnapshotCommit({
      io: localFileIO,
      table: table.metadata,
      parent,
      root: new URL('.', table.metadataLocation).href,
      content: { groups: [], removed: [], summary: { operation: 'replace' } },
      encryption: undefined,
    });
    assert.equal(snapshot['timestamp-ms'], parent['timestamp-ms'] + 1);
    assert.equal(snapshot['parent-snapshot-id'], parent['snapshot-id']);
    assert.ok(snapshot['manifest-list']);
    assert.equal(snapshot['root-manifest'], undefined);
  },
);

test('retires only the replaced blob in a carried v3 delete manifest', async (
  t) => {
  let table = await create(t, 3);
  table = await table.append(values([1, 2, 3]));
  const left = (await table.planFiles())[0].file.path;
  table = await table.append(values([4, 5, 6]));
  const right = (await table.planFiles()).find(({ file }) => file.path !== left)
    .file.path;
  table = await table.deletePositions([
    { path: left, position: 0n },
    { path: right, position: 0n },
  ]);
  const old = (await table.planFiles()).find(({ file }) => file.path === right)
    .deletes[0].file;
  table = await table.upgrade(4);
  table = await table.deletePositions([{ path: left, position: 1n }]);
  assert.deepEqual(await ids(table), [3, 5, 6]);
  const { files } = await root(table);
  const deleteManifest = files.find((file) => file.contentType === 4);
  assert.equal(deleteManifest.recordCount, 2n);
  assert.equal(deleteManifest.tracking.status, 4);
  assert.equal(
    [...decodeMumblingBitmap(deleteManifest.manifestInfo.dv).positions()]
      .length,
    1,
  );
  assert.equal(
    [
      ...decodeMumblingBitmap(
        deleteManifest.tracking.deletedPositions,
      ).positions(),
    ].length,
    1,
  );
  const kept = (await table.planFiles()).find(({ file }) => file.path === right)
    .deletes[0].file;
  assert.equal(kept.path, old.path);
  assert.equal(kept.contentOffset, old.contentOffset);
});

test(
  'reads encrypted v4 roots, leaf manifests and colocated Puffin blobs',
  async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-v4-encrypted-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    let table = await LocalTable.create(path, schema, {
      formatVersion: 4,
      properties: { 'encryption.key-id': fixtureMasterKeyId },
    });
    table = await table.append(values([1, 2, 3]), { encryption });
    const [task] = await table.planFiles({ encryption });
    table = await table.deletePositions(
      [{ path: task.file.path, position: 1n }],
      { encryption },
    );
    const [planned] = await table.planFiles({ encryption });
    assert.equal(planned.scanContext.snapshotId, current(table)['snapshot-id']);
    assert.equal(planned.deletes.length, 1);
    const [deletion] = planned.deletes;
    assert.equal(deletion.file.colocated, true);
    assert.deepEqual(deletion, {
      file: deletion.file,
      specId: planned.specId,
      snapshotId: planned.snapshotId,
      dataSequenceNumber: planned.dataSequenceNumber,
      fileSequenceNumber: planned.fileSequenceNumber,
      snapshotTimestamp: planned.snapshotTimestamp,
    });
    assert.ok(current(table)['encrypted-key-metadata']);
    assert.deepEqual(await ids(table, { encryption }), [1, 3]);
    const reader = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata),
      table.metadataLocation,
      {
        read: (location, signal) => localFileIO.read(location, signal),
      },
    );
    assert.deepEqual(await ids(reader, { encryption }), [1, 3]);
    await assert.rejects(ids(reader), /key|encryption/i);
  },
);

test(
  'inlines small v4 appends while preserving lineage, historical scans, and deletes',
  async (t) => {
    let table = await create(t, 4);
    table = await table.updateProperties({
      'commit.v4.root-inline-max-files': '2',
    });
    table = await table.append(values([1, 2]));
    const first = current(table)['snapshot-id'];
    const [original] = (await root(table)).files;
    assert.equal(original.contentType, 0);
    assert.equal(original.tracking.firstRowId, 0n);
    table = await table.append(values([3]));
    assert.deepEqual(
      (await root(table)).files.map((file) => file.contentType),
      [0, 0],
    );
    table = await table.append(values([4]));
    assert.deepEqual(
      (await root(table)).files.map((file) => file.contentType),
      [0, 0, 3],
    );
    assert.equal(table.metadata['next-row-id'], 4n);
    assert.deepEqual(
      (await table.planFiles()).map((task) => task.file.firstRowId).sort(),
      [0n, 2n, 3n],
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scanAppends())).map((row) => row.id),
      [1, 2, 3, 4],
    );

    table = await table.deletePositions([
      {
        path: new URL(original.location, table.metadata.location + '/').href,
        position: 1n,
      },
    ]);
    assert.deepEqual(await ids(table), [1, 3, 4]);
    assert.deepEqual(await ids(table, { snapshotId: first }), [1, 2]);
  },
);

test(
  'consolidates compatible v4 leaves on append without rewriting retained snapshots',
  async (t) => {
    let table = await create(t, 4);
    table = await table.updateProperties({
      'commit.v4.manifest-merge.enabled': 'true',
      'commit.manifest.min-count-to-merge': '3',
    });
    table = await table.append(values([1, 2]));
    table = await table.append(values([3, 4]));
    const parent = current(table)['snapshot-id'];
    const { files: original } = await root(table);
    const tasks = (plan) => plan.map(fileTask);
    const before = tasks(await table.planFiles());
    assert.equal(original.length, 2);
    table = await table.append(values([5]));
    const {
      files: [merged, ...other],
    } = await root(table);
    assert.equal(other.length, 0);
    assert.equal(merged.manifestInfo.existingFilesCount, 2);
    assert.equal(merged.manifestInfo.addedFilesCount, 1);
    assert.equal(merged.manifestInfo.existingRowsCount, 4n);
    assert.equal(current(table).summary['added-data-files'], '1');
    assert.equal(current(table)['added-rows'], 1n);
    assert.equal(table.metadata['next-row-id'], 5n);
    const after = tasks(await table.planFiles());
    for (const task of before) {
      assert.deepEqual(
        after.find((item) => item.file.path === task.file.path),
        task,
      );
    }
    assert.deepEqual(await ids(table), [1, 2, 3, 4, 5]);
    assert.deepEqual(await ids(table, { snapshotId: parent }), [1, 2, 3, 4]);
    assert.deepEqual(
      (await Array.fromAsync(table.scanAppends())).map((row) => row.id),
      [1, 2, 3, 4, 5],
    );
  },
);

test('keeps the historical unpartitioned spec ID of a uniform v4 leaf', async (
  t) => {
  let table = await create(t, 4);
  table = await table.append(values([1]));
  const [leaf] = (await root(table)).files;
  assert.equal(leaf.specId, 0);
  const {
    files: [data],
  } = await decodeV4Manifest(
    await localFileIO.read(table.metadata.location + '/' + leaf.location),
  );
  assert.equal(data.specId, undefined);

  table = await table.updatePartitionSpec([
    { name: 'retired_id', 'source-id': 1, transform: 'void' },
  ]);
  table = await table.append(values([2]));
  assert.deepEqual(
    (await table.planFiles()).map((file) => file.specId).sort(),
    [0, 1],
  );
  assert.deepEqual(await ids(table), [1, 2]);
});
