import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  EntryStatus,
  FileContent,
} from '../../dist/entrypoints/manifests.js';
import { encodeManifestEntries }
  from '../../dist/manifests/avro/write-entries.js';
import { openPuffin } from '../../dist/entrypoints/puffin.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeDeletionVector }
  from '../../dist/deletes/deletion-vector.js';
import { create, ids as snapshotIds, values } from './snapshot-fixture.mjs';
import { encodeRows } from '../../dist/entrypoints/avro.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'region', type: 'string', required: true },
  ],
};
const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'region', transform: 'identity' },
  ],
};
const ids = async (table) =>
  (await Array.fromAsync(table.scan()))
    .map((row) => row.id)
    .sort((a, b) => a - b);

for (const formatVersion of [2, 3]) {
  test(`a v4 manifest rewrite preserves v${formatVersion
    } deletes for a file with an escaped partition`, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-v4-delete-paths-'));
    t.after(() => rm(directory, { force: true, recursive: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion,
      partitionSpec,
    });
    table = await table.append([
      { id: 1, region: 'a/b' },
      { id: 2, region: 'a/b' },
      { id: 3, region: 'plain' },
    ]);
    const original = (await table.planFiles()).find(
      (task) => task.file.partition.region === 'a/b',
    );
    const { path } = original.file;
    assert.match(path, /^file:\/[^/].*\/region=a%2Fb\//);
    table = await table.deletePositions([{ path, position: 0n }]);
    table = await table.upgrade(4);
    const previous = table.metadata['current-snapshot-id'];
    assert.deepEqual(await ids(table), [2, 3]);

    table = await table.rewriteManifests();
    table = await LocalTable.open(directory);
    assert.deepEqual(await ids(table), [2, 3]);
    const rewritten = (await table.planFiles()).find(
      (task) => task.file.partition.region === 'a/b',
    );
    assert.equal(rewritten.file.path, path);
    assert.equal(rewritten.dataSequenceNumber, original.dataSequenceNumber);
    assert.equal(rewritten.fileSequenceNumber, original.fileSequenceNumber);
    assert.equal(rewritten.deletes.length, 1);
    assert.equal(rewritten.deletes[0].file.referencedDataFile, path);
    const diff = await table.diffSnapshotFiles(
      previous,
      table.metadata['current-snapshot-id'],
    );
    assert.deepEqual(
      [
        diff.addedDataFiles,
        diff.removedDataFiles,
        diff.addedDeleteFiles,
        diff.removedDeleteFiles,
      ],
      [[], [], [], []],
    );

    table = await table.deletePositions([{ path, position: 1n }]);
    assert.deepEqual(await ids(table), [3]);
    table = await table.rewriteManifests();
    assert.deepEqual(await ids(table), [3]);
    const task = (await table.planFiles()).find(
      (task) => task.file.path === path,
    );
    assert.equal(task.file.deletionVector.cardinality, 2n);
  });

  test(`v4 resolves bare v${formatVersion
    } data paths and their retained deletes together`, async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-v4-bare-delete-paths-'),
    );
    t.after(() => rm(directory, { force: true, recursive: true }));
    const path = join(directory, 'external.avro');
    const manifest = join(directory, 'legacy-manifest.avro');
    const rows = [
      { id: 1, region: 'east' },
      { id: 2, region: 'east' },
    ];
    const bytes = encodeRows(schema, rows);
    await writeFile(path, bytes);
    await writeFile(
      manifest,
      encodeManifestEntries(
        { version: 2, schema, spec: partitionSpec, content: FileContent.Data },
        [
          {
            status: EntryStatus.Added,
            snapshotId: null,
            dataSequenceNumber: null,
            fileSequenceNumber: null,
            file: {
              content: FileContent.Data,
              format: 'AVRO',
              path,
              partition: { region: 'east' },
              recordCount: 2n,
              fileSize: BigInt(bytes.byteLength),
            },
          },
        ],
        new Map([['region', 'string']]),
      ),
    );
    let table = await LocalTable.create(join(directory, 'table'), schema, {
      formatVersion,
      partitionSpec,
    });
    table = await table.appendManifests([manifest]);
    assert.equal((await table.planFiles())[0].file.path, path);
    table = await table.deletePositions([{ path, position: 0n }]);
    table = await table.upgrade(4);
    const prior = table.metadata['current-snapshot-id'];
    const absolute = `file:${path}`;
    assert.deepEqual(await ids(table), [2]);
    assert.equal((await table.planFiles())[0].file.path, absolute);
    table = await table.rewriteManifests();
    assert.deepEqual(await ids(table), [2]);
    const after = table.metadata['current-snapshot-id'];
    const diff = await table.diffSnapshotFiles(prior, after);
    assert.deepEqual(
      [
        diff.addedDataFiles,
        diff.removedDataFiles,
        diff.addedDeleteFiles,
        diff.removedDeleteFiles,
      ],
      [[], [], [], []],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scanChanges({ fromSnapshotExclusive: prior, mode: 'file' }),
      ),
      [],
    );
    const [task] = await table.planFiles();
    assert.equal(task.file.path, absolute);
    assert.equal(task.deletes[0].file.referencedDataFile, absolute);
    table = await table.deletePositions([{ path: absolute, position: 1n }]);
    assert.deepEqual(await ids(table), []);
    const changes = await Array.fromAsync(
      table.scanChanges({ fromSnapshotExclusive: after }),
    );
    assert.deepEqual(
      changes.map(({ type, row }) => [type, row.id]),
      [['DELETE', 2]],
    );
    assert.equal(
      (await table.planFiles())[0].file.deletionVector.cardinality,
      2n,
    );
  });
}

test('v4 scans validate colocated vector footers and row positions', async (t) => {
  let table = await create(t, 4);
  table = await table.append(values([1, 2]));
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 0n }]);
  assert.deepEqual(await snapshotIds(table), [2]);
  const tasks = structuredClone(await table.planFiles());
  assert.deepEqual(await Array.fromAsync(table.scan({}, tasks)), [{ id: 2 }]);
  await assert.rejects(
    snapshotIds(table, { readLimits: { puffinFooterBytes: 1 } }),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
  const [{ file: updated }] = await table.planFiles();
  const vector = updated.deletionVector;
  const path = new URL(vector.location);
  const original = await readFile(path);
  const invalidFooter = Buffer.from(original);
  const property = invalidFooter.indexOf('referenced-data-file');
  assert.ok(property >= 0);
  invalidFooter[property] = 120;
  await writeFile(path, invalidFooter);
  await assert.rejects(snapshotIds(table), /requires a referenced data file/);

  const [blob] = (await openPuffin(original)).blobs;
  const wrongTarget = Buffer.from(original);
  const target = wrongTarget.indexOf(blob.properties['referenced-data-file']);
  assert.ok(target >= 0);
  wrongTarget[target] = 120;
  await writeFile(path, wrongTarget);
  await assert.rejects(snapshotIds(table), /references a different data file/);

  const invalidPosition = Buffer.from(original);
  const replacement = encodeDeletionVector([10n]).bytes;
  assert.equal(BigInt(replacement.length), vector.sizeInBytes);
  invalidPosition.set(replacement, Number(vector.offset));
  await writeFile(path, invalidPosition);
  await assert.rejects(snapshotIds(table), /position out of range: 10/);
});
