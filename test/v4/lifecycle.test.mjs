import assert from 'node:assert/strict';
import { access, mkdtemp, rm, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { EntryStatus } from '../../dist/entrypoints/manifests.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { liveTracking, readV4Root }
  from '../../dist/manifests/v4/read-tree.js';
import { TrackedContent } from '../../dist/manifests/wire.js';
import { checkRowIdAllocation }
  from '../../dist/write/snapshot/prepare-manifest-list.js';
import { replaceImportedV2FileCount } from '../writes/append-files-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: true, type: 'int' }],
};
const head = ({ metadata }) =>
  metadata.snapshots.find(
    (snapshot) => snapshot['snapshot-id'] === metadata['current-snapshot-id'],
  );
const currentRows = async (table) =>
  (await Array.fromAsync(table.scan()))
    .map((row) => row.id)
    .sort((a, b) => a - b);

test('v4 reuses legacy lineage validation across metadata refreshes', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-v4-legacy-cache-'));
  t.after(() => rm(directory, { force: true, recursive: true }));
  let table = await LocalTable.create(directory, schema, { formatVersion: 2 });
  for (const id of [1, 2, 3]) {
    table = await table.append([{ id }]);
  }
  table = await table.upgrade(4);
  const reads = [];
  const io = {
    read(path) {
      reads.push(path);
      return localFileIO.read(path);
    },
  };
  await checkRowIdAllocation(io, table.metadata);
  assert.equal(new Set(reads).size, 3);
  await checkRowIdAllocation(io, table.metadata);
  assert.equal(reads.length, 3);

  const invalid = structuredClone(table.metadata);
  invalid.snapshots[0]['sequence-number'] = 0n;
  await assert.rejects(checkRowIdAllocation(io, invalid), /positive sequence/);
  await assert.rejects(checkRowIdAllocation(io, invalid), /positive sequence/);
  assert.equal(reads.length, 5);
});

test('validates legacy physical row counts before assigning v4 IDs', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-v4-lineage-'));
  t.after(() => rm(directory, { force: true, recursive: true }));
  let table = await LocalTable.create(directory, schema, { formatVersion: 2 });
  const path = new URL('legacy.parquet', table.metadata.location + '/');
  const data = encodeParquet(schema, [{ id: 1 }, { id: 2 }, { id: 3 }]);
  await writeFile(path, data);
  table = await table.appendFiles([{
    path: path.href,
    format: 'PARQUET',
    fileSize: BigInt(data.length),
    recordCount: 3n,
  }]);
  table = await replaceImportedV2FileCount(table, schema, 1n);
  table = await table.upgrade(4);
  const parent = head(table)['snapshot-id'];
  await assert.rejects(table.append([{ id: 4 }]), /expected 1, found 3/);
  assert.equal(head(await LocalTable.open(directory))['snapshot-id'], parent);

  const { table: repaired } = await table.repairFileMetrics({ dryRun: false });
  const committed = await repaired.append([{ id: 4 }]);
  const rows = await Array.fromAsync(committed.scan({ lineage: true }));
  assert.deepEqual(rows.map((row) => row.id), [1, 2, 3, 4]);
  assert.ok(rows.every((row) => typeof row._row_id === 'bigint'));
  assert.equal(new Set(rows.map((row) => row._row_id)).size, 4);
  assert.equal(await committed.countRows(), 4n);
});

test(
  'v4 staged transactions retain root dependencies and support incremental metadata reads',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-v4-lifecycle-'));
    t.after(() => rm(directory, { force: true, recursive: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 4,
    });
    table = await table.transaction(async (transaction) => {
      await transaction.table.append([{ id: 1 }, { id: 2 }]);
      await transaction.table.append([{ id: 3 }]);
    });
    table = await LocalTable.open(directory);
    assert.deepEqual(await currentRows(table), [1, 2, 3]);
    assert.deepEqual(
      (await Array.fromAsync(table.scanAppends()))
        .map((row) => row.id)
        .sort((a, b) => a - b),
      [1, 2, 3],
    );
    const previously = head(table);
    const file = (await table.planFiles()).find(
      (task) => task.file.recordCount === 2n,
    ).file.path;
    table = await table.deletePositions([{ path: file, position: 0n }]);
    const deleted = head(table);
    const diff = await table.diffSnapshotFiles(
      previously['snapshot-id'],
      deleted['snapshot-id'],
    );
    assert.deepEqual(
      diff.modifiedDataFiles.map(({ before, after }) => [
        before.path,
        after.path,
      ]),
      [[file, file]],
    );
    assert.equal(diff.addedDataFiles.length, 0);
    assert.equal(diff.removedDataFiles.length, 0);
    assert.equal(diff.addedDeleteFiles.length, 1);
    assert.equal(diff.addedDeleteFiles[0].referencedDataFile, file);
    assert.deepEqual(
      (await Array.fromAsync(table.scanMetadata('position_deletes'))).map(
        (row) => row.pos,
      ),
      [0n],
    );
    const [partition] = await Array.fromAsync(table.scanMetadata('partitions'));
    assert.equal(partition.dv_count, 1);
    assert.equal(partition.total_record_count, 2n);
    const snapshots = await Array.fromAsync(table.scanMetadata('snapshots'));
    assert.equal(snapshots.at(-1).root_manifest, deleted['root-manifest']);

    table = await table.expireSnapshots({
      retainLast: 1,
      olderThan: deleted['timestamp-ms'],
      cleanupLevel: 'all',
    });
    await assert.rejects(access(new URL(previously['root-manifest'])), {
      code: 'ENOENT',
    });
    await access(new URL(deleted['root-manifest']));
    await access(new URL(diff.addedDeleteFiles[0].path));
    assert.deepEqual(await currentRows(table), [2, 3]);
  },
);

test('v4 cleanup preserves tagged files and an in-flight append', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-v4-cleanup-'));
  t.after(() => rm(directory, { force: true, recursive: true }));
  const rowSchema = {
    ...schema,
    fields: [
      ...schema.fields,
      { id: 2, name: 'price', required: true, type: 'int' },
    ],
  };
  let table = await LocalTable.create(directory, rowSchema, {
    formatVersion: 4,
  });
  table = await table.append([{ id: 1, price: 10 }, { id: 2, price: 20 }]);
  const initial = head(table);
  const [base] = await table.planFiles();
  table = await table.deletePositions([{ path: base.file.path, position: 1n }]);
  const superseded = head(table);
  const [before] = await table.planFiles();
  const location = (path) =>
    new URL(path, table.metadata.location + '/').href;
  const leafPaths = async (snapshot) =>
    (await readV4Root(localFileIO, table.metadata, snapshot)).files
      .filter((file) =>
        file.contentType === TrackedContent.DataManifest && liveTracking(file),
      )
      .map((file) => location(file.location));
  const oldFiles = [
    initial['root-manifest'], superseded['root-manifest'],
    before.file.deletionVector.location,
  ];

  table = await table.updateWhere(
    { op: 'eq', column: 'id', value: 1 },
    { price: 100 },
    { columnFiles: true },
  );
  const tagged = head(table);
  const [taggedTask] = await table.planFiles();
  const [sharedLeaf] = await leafPaths(tagged);
  const [column] = taggedTask.file.columnFiles;
  const vector = taggedTask.file.deletionVector.location;
  table = await table.setRef('saved', tagged['snapshot-id'], 'tag');
  table = await table.append([{ id: 3, price: 30 }]);
  const latest = head(table);
  assert.ok(sharedLeaf);
  assert.notEqual(vector, before.file.deletionVector.location);
  const latestLeaves = await leafPaths(latest);
  assert.ok(latestLeaves.includes(sharedLeaf));
  const shared = (await table.planFiles()).find(
    ({ file }) => file.path === base.file.path,
  );
  assert.deepEqual(shared.file.columnFiles, [column]);
  assert.equal(shared.file.deletionVector.location, vector);

  const retained = [
    tagged['root-manifest'], latest['root-manifest'],
    sharedLeaf, base.file.path, column.location, vector,
  ];
  await Promise.all(oldFiles.map((path) => access(new URL(path))));
  table = await table.expireSnapshots({
    olderThan: latest['timestamp-ms'],
    cleanupLevel: 'all',
  });
  assert.deepEqual(
    table.metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
    [tagged['snapshot-id'], latest['snapshot-id']],
  );
  for (const path of oldFiles) {
    await assert.rejects(access(new URL(path)), { code: 'ENOENT' }, path);
  }
  await Promise.all(retained.map((path) => access(new URL(path))));

  const orphan = new URL(location('data/abandoned.parquet'));
  await writeFile(orphan, '');
  const aged = new Date(0);
  await Promise.all([...retained, orphan.href].map((path) =>
    utimes(new URL(path), aged, aged),
  ));
  const staged = Promise.withResolvers();
  const resume = Promise.withResolvers();
  const writer = table.transaction(async (transaction) => {
    const draft = await transaction.table.append([{ id: 4, price: 40 }]);
    const snapshot = head(draft);
    const [task] = await draft.planFiles({
      where: { op: 'eq', column: 'id', value: 4 },
    });
    const stagedLeaves = (await leafPaths(snapshot)).filter(
      (path) => !latestLeaves.includes(path),
    );
    assert.equal(stagedLeaves.length, 1);
    staged.resolve([
      snapshot['root-manifest'], task.file.path, ...stagedLeaves,
    ]);
    await resume.promise;
  });
  writer.catch(staged.reject);

  try {
    const stagedFiles = await staged.promise;
    await Promise.all(stagedFiles.map((path) => access(new URL(path))));
    const preview = await table.removeOrphanFiles();
    assert.equal(preview.metadataLocation, table.metadataLocation);
    assert.deepEqual(preview.candidates, [orphan.href]);
    await access(orphan);
    const cleanup = table.removeOrphanFiles({ dryRun: false });
    if (process.versions.deno) {
      await assert.rejects(cleanup, { icebergCode: 'UNSUPPORTED_FEATURE' });
      await access(orphan);
    } else {
      assert.deepEqual((await cleanup).deleted, [orphan.href]);
      await assert.rejects(access(orphan), { code: 'ENOENT' });
    }
    await Promise.all([...retained, ...stagedFiles].map((path) =>
      access(new URL(path)),
    ));
  } finally {
    resume.resolve();
    await writer;
  }

  table = await LocalTable.open(directory);
  const rows = await Array.fromAsync(table.scan());
  assert.deepEqual(rows.sort((a, b) => a.id - b.id), [
    { id: 1, price: 100 },
    { id: 3, price: 30 },
    { id: 4, price: 40 },
  ]);
  assert.deepEqual(await Array.fromAsync(table.scan({ ref: 'saved' })), [
    { id: 1, price: 100 },
  ]);
});

test(
  'v4 exposes current leaf bitmap deletions and replacements as metadata entries',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-v4-metadata-entries-'),
    );
    t.after(() => rm(directory, { force: true, recursive: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 4,
    });
    table = await table.append([{ id: 1 }, { id: 2 }, { id: 3 }], {
      maxRowsPerFile: 1,
    });
    const [remove] = await table.planFiles({
      where: { op: 'eq', column: 'id', value: 1 },
    });
    const [replace] = await table.planFiles({
      where: { op: 'eq', column: 'id', value: 2 },
    });
    table = await table.removeFiles([remove.file.path]);
    const removedSnapshot = head(table)['snapshot-id'];
    const deleted = async (name, options) =>
      (await Array.fromAsync(table.scanMetadata(name, options)))
        .filter((entry) => entry.status === EntryStatus.Deleted)
        .map((entry) => [entry.data_file.file_path, entry.snapshot_id]);
    assert.deepEqual(await deleted('entries'), [
      [remove.file.path, removedSnapshot],
    ]);
    assert.ok(
      (await Array.fromAsync(table.scanMetadata('manifests'))).some(
        (row) => row.deleted_data_files_count === 1,
      ),
    );
    assert.deepEqual(await currentRows(table), [2, 3]);

    table = await table.deletePositions([
      { path: replace.file.path, position: 0n },
    ]);
    const replacedSnapshot = head(table)['snapshot-id'];
    assert.deepEqual(await deleted('entries'), [
      [replace.file.path, replacedSnapshot],
    ]);
    assert.deepEqual(
      await deleted('entries', { snapshotId: removedSnapshot }),
      [[remove.file.path, removedSnapshot]],
    );
    assert.deepEqual(await currentRows(table), [3]);
    table = await table.append([{ id: 4 }]);
    assert.deepEqual(await deleted('entries'), []);
    assert.deepEqual(await deleted('all_entries'), [
      [replace.file.path, replacedSnapshot],
      [remove.file.path, removedSnapshot],
    ]);
  },
);

test('concurrent v4 appends rebase over an upgraded v1 snapshot', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-v4-retry-'));
  t.after(() => rm(directory, { force: true, recursive: true }));
  let table = await LocalTable.create(directory, schema, {
    formatVersion: 1,
    durability: 'buffered',
  });
  table = await table.append([{ id: 1 }]);
  const legacy = head(table);
  const upgraded = await table.upgrade(4);
  await Promise.all([
    upgraded.append([{ id: 2 }]),
    upgraded.append([{ id: 3 }]),
  ]);
  const current = await LocalTable.open(directory);
  assert.deepEqual(await currentRows(current), [1, 2, 3]);
  assert.deepEqual(
    await Array.fromAsync(current.scan({ snapshotId: legacy['snapshot-id'] })),
    [{ id: 1 }],
  );
  const rowsWithLineage = await Array.fromAsync(
    current.scan({ lineage: true }),
  );
  assert.equal(new Set(rowsWithLineage.map((row) => row._row_id)).size, 3);
  assert.ok(rowsWithLineage.every((row) => typeof row._row_id === 'bigint'));
});
