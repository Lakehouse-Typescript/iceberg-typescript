import assert from 'node:assert/strict';
import { test } from 'node:test';
import { encodeV4Manifest } from '../../dist/manifests/v4/codec.js';
import {
  readV4Leaf,
  readV4Root,
  readV4SnapshotManifestReads,
} from
  '../../dist/manifests/v4/read-tree.js';
import { ManifestContent, TrackedContent } from
  '../../dist/manifests/wire.js';

const table = {
  location: '/warehouse/events/table',
  'format-version': 4,
  'current-schema-id': 0,
  'default-spec-id': 0,
  schemas: [{
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  }],
  'partition-specs': [{ 'spec-id': 0, fields: [] }],
};
const tracking = {
  status: 1,
  snapshotId: 7n,
  dataSequenceNumber: 2n,
  fileSequenceNumber: 2n,
  firstRowId: 0n,
};
const dataFile = {
  contentType: TrackedContent.Data,
  tracking,
  location: 'data/file.parquet',
  fileFormat: 'PARQUET',
  recordCount: 3n,
  fileSize: 100n,
};
const manifestInfo = {
  formatVersion: 4,
  addedFilesCount: 1,
  existingFilesCount: 0,
  modifiedFilesCount: 0,
  deletedFilesCount: 0,
  replacedFilesCount: 0,
  addedRowsCount: 3n,
  existingRowsCount: 0n,
  modifiedRowsCount: 0n,
  deletedRowsCount: 0n,
  replacedRowsCount: 0n,
  minSequenceNumber: 2n,
};

function fileIO(bytes) {
  const reads = [];
  return {
    reads,
    io: {
      async read(path) {
        reads.push(path);
        return bytes;
      },
    },
  };
}

test('validates v4 root tracking before returning the root', async () => {
  const bytes = encodeV4Manifest([dataFile], { schemaId: 0 });
  const { io, reads } = fileIO(bytes);
  const result = await readV4Root(io, table, {
    'root-manifest': 'metadata/root.parquet',
    'timestamp-ms': 1234,
  });
  assert.equal(result.schemaId, 0);
  assert.equal(result.length, BigInt(bytes.byteLength));
  assert.equal(result.files[0].tracking.snapshotTimestamp, 1234000n);
  assert.deepEqual(reads, ['/warehouse/events/table/metadata/root.parquet']);

  await assert.rejects(readV4Root(io, table, {}), /Missing v4 root manifest/);
  const empty = encodeV4Manifest([], { schemaId: 0 });
  assert.deepEqual(
    (await readV4Root(fileIO(empty).io, table, {
      'root-manifest': 'metadata/root.parquet',
      'timestamp-ms': 1234,
    })).files,
    [],
  );
  const incomplete = encodeV4Manifest([{
    ...dataFile,
    tracking: { status: 1 },
  }], { schemaId: 0 });
  await assert.rejects(
    readV4Root(fileIO(incomplete).io, table, {
      'root-manifest': 'metadata/root.parquet',
      'timestamp-ms': 1234,
    }),
    /Incomplete manifest entry/,
  );
  const missingFirstRow = encodeV4Manifest([{
    ...dataFile,
    tracking: { ...tracking, firstRowId: undefined },
  }], { schemaId: 0 });
  await assert.rejects(
    readV4Root(fileIO(missingFirstRow).io, table, {
      'root-manifest': 'metadata/root.parquet',
      'timestamp-ms': 1234,
    }),
    /Incomplete manifest entry/,
  );
});

test('validates v4 leaf descriptors and entry counts', async () => {
  const bytes = encodeV4Manifest([dataFile], { schemaId: 0 });
  const descriptor = {
    contentType: TrackedContent.DataManifest,
    tracking,
    location: 'metadata/leaf.parquet',
    fileFormat: 'PARQUET',
    recordCount: 1n,
    fileSize: BigInt(bytes.byteLength),
    manifestInfo,
  };
  const { io } = fileIO(bytes);
  const result = await readV4Leaf(io, table, descriptor);
  assert.equal(result.files.length, 1);

  for (const invalid of [
    { ...descriptor, manifestInfo: { ...manifestInfo, formatVersion: 0 } },
    { ...descriptor, contentType: TrackedContent.DeleteManifest },
    { ...descriptor, fileFormat: 'AVRO' },
  ]) {
    await assert.rejects(readV4Leaf(io, table, invalid),
      /Invalid v4 leaf manifest/);
  }
  await assert.rejects(
    readV4Leaf(io, table, { ...descriptor, recordCount: 2n }),
    /record_count/,
  );
  await assert.rejects(readV4Leaf(io, table, {
    ...descriptor,
    manifestInfo: {
      ...manifestInfo,
      addedFilesCount: 0,
      existingFilesCount: 1,
      addedRowsCount: 0n,
      existingRowsCount: 3n,
    },
  }), /status counts disagree/);
});

test('builds descriptors for legacy v4 delete manifests', async () => {
  const bytes = encodeV4Manifest([{
    contentType: TrackedContent.DeleteManifest,
    tracking: { ...tracking, firstRowId: undefined },
    location: 'metadata/delete.avro',
    fileFormat: 'AVRO',
    recordCount: 1n,
    fileSize: 100n,
    specId: 0,
    manifestInfo: { ...manifestInfo, formatVersion: 0 },
  }], { schemaId: 0 });
  const { io } = fileIO(bytes);
  const reads = await readV4SnapshotManifestReads(io, table, {
    'root-manifest': 'metadata/root.parquet',
    'snapshot-id': 7n,
    'sequence-number': 2n,
    'timestamp-ms': 1234,
  });
  assert.equal(reads.length, 1);
  assert.equal(reads[0].content, ManifestContent.Deletes);
  assert.equal(reads[0].cached[0].firstRowId, null);
  assert.ok(reads[0].cached[0].legacyAbsolutePaths);
});

test('skips pruned leaves and tracks their referenced column files', async () => {
  const leaf = {
    contentType: TrackedContent.DataManifest,
    tracking,
    location: 'metadata/leaf.parquet',
    fileFormat: 'PARQUET',
    recordCount: 1n,
    fileSize: 100n,
    specId: 0,
    columnFiles: [{
      location: 'metadata/leaf-column.parquet',
      fieldIds: [1],
      fileFormat: 'PARQUET',
      fileSize: 100n,
    }],
    manifestInfo,
  };
  const retiredDelete = {
    contentType: TrackedContent.DeleteManifest,
    tracking: { ...tracking, status: 2, firstRowId: undefined },
    location: 'metadata/retired.avro',
    fileFormat: 'AVRO',
    recordCount: 1n,
    fileSize: 100n,
    specId: 0,
    manifestInfo: { ...manifestInfo, formatVersion: 0 },
  };
  const prunedLeaf = {
    ...leaf,
    location: 'metadata/pruned-leaf.parquet',
    columnFiles: undefined,
    contentStats: new Map([[1, {
      boundType: 'int',
      lowerBound: 0,
      upperBound: 10,
    }]]),
    tightStats: true,
  };
  const bytes = encodeV4Manifest(
    [dataFile, leaf, prunedLeaf, retiredDelete],
    {
      schemaId: 0,
      contentStatsFields: [{ id: 1, name: 'id', type: 'int' }],
    },
  );
  const referenced = new Set();
  let skipped;
  const reads = await readV4SnapshotManifestReads(
    fileIO(bytes).io,
    table,
    {
      'root-manifest': 'metadata/root.parquet',
      'snapshot-id': 7n,
      'sequence-number': 2n,
      'timestamp-ms': 1234,
    },
    undefined,
    {
      statsFields: new Set([1]),
      verifyManifests: false,
      mayReadLeaf: () => false,
      skippedLeaf: (count) => { skipped = count; },
    },
    undefined,
    referenced,
  );
  assert.equal(reads.length, 2);
  assert.equal(reads[0].content, ManifestContent.Data);
  assert.equal(skipped, 1);
  assert.deepEqual([...referenced].sort(), [
    '/warehouse/events/table/metadata/leaf-column.parquet',
    '/warehouse/events/table/metadata/leaf.parquet',
    '/warehouse/events/table/metadata/pruned-leaf.parquet',
  ]);
});
