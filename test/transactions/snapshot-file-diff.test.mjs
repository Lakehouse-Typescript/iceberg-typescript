import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const dataRows = (ids) => ids.map((id) => ({ id: BigInt(id) }));
const head = (table) => table.metadata['current-snapshot-id'];

async function create(t, formatVersion) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-snapshot-file-diff-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  return LocalTable.create(root, schema, {
    formatVersion,
    properties: { 'commit.manifest-merge.enabled': 'false' },
  });
}

test('diffs sibling branch snapshots, skipping shared manifest bodies', async (
  t) => {
  let table = await create(t, 2);
  table = await table.append(dataRows([1]));
  const shared = (
    await loadSnapshotManifests(
      localFileIO,
      selectSnapshot(table.metadata),
      table.metadata,
    )
  )[0].path;
  table = await table.setRef('side', head(table));
  table = await table.append(dataRows([2]));
  const [mainFile] = await table.planFiles({
    where: { op: 'eq', column: 'id', value: 2n },
  });
  const main = head(table);
  table = await table.append(dataRows([3]), { branch: 'side' });
  const side = table.metadata.refs.side['snapshot-id'];
  const [sideFile] = await table.planFiles({
    ref: 'side',
    where: { op: 'eq', column: 'id', value: 3n },
  });
  const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
    async read(path, signal) {
      assert.ok(
        path.includes('/metadata/') && path !== shared,
        `unexpected snapshot diff read ${path}`,
      );
      return localFileIO.read(path, signal);
    },
  });
  assert.deepEqual(await opened.diffSnapshotFiles(main, side), {
    fromSnapshotId: main,
    toSnapshotId: side,
    addedDataFiles: [sideFile.file],
    removedDataFiles: [mainFile.file],
    modifiedDataFiles: [],
    addedDeleteFiles: [],
    removedDeleteFiles: [],
  });
  table = await table.rewriteManifests();
  const changed = await table.diffSnapshotFiles(main, head(table));
  assert.deepEqual(
    [changed.addedDataFiles, changed.removedDataFiles],
    [[], []],
  );
  await assert.rejects(table.diffSnapshotFiles(0n, main), /Unknown snapshot/);
});

test(
  'includes before and after metadata for a v4 column-file change on the same base file',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-snapshot-overlay-diff-'),
    );
    t.after(() => rm(root, { force: true, recursive: true }));
    const columns = [
      ...schema.fields,
      { id: 2, name: 'value', type: 'int', required: true },
    ];
    let table = await LocalTable.create(
      root,
      { ...schema, fields: columns },
      { formatVersion: 4 },
    );
    table = await table.append([
      { id: 1n, value: 10 },
      { id: 2n, value: 20 },
    ]);
    const before = head(table);
    const [base] = await table.planFiles();
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1n },
      { value: 11 },
      { columnFiles: true },
    );
    const [updated] = await table.planFiles();
    const after = head(table);
    assert.equal(updated.file.path, base.file.path);
    assert.deepEqual(await table.diffSnapshotFiles(before, after), {
      fromSnapshotId: before,
      toSnapshotId: after,
      addedDataFiles: [],
      removedDataFiles: [],
      modifiedDataFiles: [{ before: base.file, after: updated.file }],
      addedDeleteFiles: [],
      removedDeleteFiles: [],
    });
    assert.deepEqual(
      (await table.diffSnapshotFiles(after, before)).modifiedDataFiles,
      [{ before: updated.file, after: base.file }],
    );
    table = await table.rewriteManifests({ refreshStatistics: true });
    assert.deepEqual(
      (await table.diffSnapshotFiles(after, head(table))).modifiedDataFiles,
      [],
    );
  },
);

test(
  'diffs vectors that share a Puffin object and allows retirement without changing historic scans',
  async (t) => {
    let table = await create(t, 3);
    table = await table.append(dataRows([1, 2, 3, 4]), {
      format: 'avro',
      maxRowsPerFile: 2,
    });
    const [first, second] = await table.planFiles();
    table = await table.deletePositions(
      [first, second].map(({ file }) => ({ path: file.path, position: 0n })),
    );
    const before = head(table);
    const vectors = await Array.fromAsync(table.scanMetadata('delete_files'));
    assert.equal(vectors.length, 2);
    assert.equal(vectors[0].file_path, vectors[1].file_path);
    const removed = await table.removeFiles([first.file.path]);
    const result = await removed.diffSnapshotFiles(before, head(removed));
    assert.equal(result.removedDeleteFiles.length, 1);
    assert.equal(
      result.removedDeleteFiles[0].referencedDataFile,
      first.file.path,
    );
    assert.equal(result.removedDeleteFiles[0].path, vectors[0].file_path);
    assert.equal(
      (await Array.fromAsync(removed.scan({ snapshotId: before }))).length,
      2,
    );
  },
);

test(
  'cleans dangling equality deletes and rechecks the current head',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append(dataRows([1, 2, 3]), {
      format: 'avro',
      maxRowsPerFile: 1,
    });
    const [removedFile] = await table.planFiles({
      where: { op: 'eq', column: 'id', value: 1n },
    });
    table = await table.deleteEqual(['id'], dataRows([1]), { format: 'avro' });
    table = await table.deleteEqual(['id'], dataRows([2]), { format: 'avro' });
    table = await table.removeFiles([removedFile.file.path]);
    assert.equal(
      (await Array.fromAsync(table.scanMetadata('delete_files'))).length,
      2,
    );
    const before = head(table);
    const cleaned = await table.removeDanglingDeletes();
    assert.equal(
      (await cleaned.diffSnapshotFiles(before, head(cleaned)))
        .removedDeleteFiles.length,
      1,
    );
    assert.equal(
      (await Array.fromAsync(cleaned.scanMetadata('delete_files'))).length,
      1,
    );
    assert.deepEqual(await Array.fromAsync(cleaned.scan()), dataRows([3]));
    assert.equal(await cleaned.removeDanglingDeletes(), cleaned);
    const refreshed = await table.removeDanglingDeletes();
    assert.equal(refreshed.metadataLocation, cleaned.metadataLocation);
    assert.equal(
      (
        await Array.fromAsync(
          cleaned.scanMetadata('delete_files', { snapshotId: before }),
        )
      ).length,
      2,
    );
  },
);
