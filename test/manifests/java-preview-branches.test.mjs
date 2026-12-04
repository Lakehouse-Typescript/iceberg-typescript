import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  encodeJavaPreviewParquetManifest,
  readJavaPreviewParquetManifest,
  readJavaPreviewParquetManifestSchema,
} from '../../dist/manifests/compat/java-preview.js';
import {
  EntryStatus,
  FileContent,
  ManifestContent,
} from '../../dist/entrypoints/manifests.js';
import { encodeParquetMetadata } from '../../dist/parquet/write/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const spec = { 'spec-id': 0, fields: [] };
const types = new Map();
const descriptor = {
  partitionSpecId: 0,
  content: ManifestContent.Data,
  sequenceNumber: 1n,
  snapshotId: 7n,
  firstRowId: 20n,
};

function entry(file = {}, values = {}) {
  return {
    status: EntryStatus.Existing,
    snapshotId: null,
    dataSequenceNumber: 5n,
    fileSequenceNumber: 6n,
    ...values,
    file: {
      content: FileContent.Data,
      path: 'file:///data.parquet',
      format: 'PARQUET',
      partition: {},
      recordCount: 2n,
      fileSize: 128n,
      ...file,
    },
  };
}

function encode(content, entries, targetSpec = spec, targetTypes = types) {
  return encodeJavaPreviewParquetManifest(
    schema, targetSpec, content, entries, targetTypes,
  );
}

test('reads optional Java preview metadata and explicit entry metrics', async () => {
  const bytes = encode(ManifestContent.Data, [entry({
    keyMetadata: Uint8Array.of(4, 5),
    splitOffsets: [10n, 20n],
    columnSizes: new Map([[1, 128n]]),
    lowerBounds: new Map([[1, Uint8Array.of(1)]]),
  })]);
  const result = await readJavaPreviewParquetManifest(bytes, descriptor, spec);
  assert.equal(result.entries[0].snapshotId, 7n);
  assert.equal(result.entries[0].dataSequenceNumber, 5n);
  assert.equal(result.entries[0].fileSequenceNumber, 6n);
  assert.deepEqual(result.entries[0].file.splitOffsets, [10n, 20n]);
  assert.deepEqual([...result.entries[0].file.keyMetadata], [4, 5]);
  assert.equal(result.entries[0].file.columnSizes.get(1), 128n);
  assert.deepEqual(
    [...result.entries[0].file.lowerBounds.get(1)],
    [1],
  );

  const headerOnly = encodeParquetMetadata(schema, [], [
    { key: 'format-version', value: '4' },
  ]);
  assert.equal(readJavaPreviewParquetManifestSchema(headerOnly), undefined);
  const wrongVersion = encodeParquetMetadata(schema, [], [
    { key: 'format-version', value: '3' },
  ]);
  assert.throws(() => readJavaPreviewParquetManifestSchema(wrongVersion),
    /Expected Java v4 preview/);
});

test('rejects Java preview schema, spec, content, and status mismatches', async () => {
  const bytes = encode(ManifestContent.Data, [entry()]);
  await assert.rejects(
    readJavaPreviewParquetManifest(
      bytes, { ...descriptor, partitionSpecId: 1 }, spec,
    ),
    /partition spec does not match/,
  );
  await assert.rejects(
    readJavaPreviewParquetManifest(
      bytes, { ...descriptor, content: ManifestContent.Deletes }, spec,
    ),
    /content does not match/,
  );
  await assert.rejects(
    readJavaPreviewParquetManifest(bytes, descriptor, {
      'spec-id': 0,
      fields: [{ name: 'region', 'field-id': 1000 }],
    }),
    /Missing or invalid Java v4 manifest partition field/,
  );
  const invalidStatus = encode(ManifestContent.Data, [
    entry({}, { status: 99 }),
  ]);
  await assert.rejects(
    readJavaPreviewParquetManifest(invalidStatus, descriptor, spec),
    /Invalid Java v4 manifest entry status/,
  );
  assert.throws(
    () => encode(ManifestContent.Deletes, [entry()]),
    /Manifest mixes data and delete files/,
  );
  assert.throws(
    () => encode(ManifestContent.Data, [entry()], {
      'spec-id': 0,
      fields: [{ name: 'region', 'field-id': 1000 }],
    }),
    /Missing manifest partition type/,
  );
});

test('rejects Java preview delete files that carry a first row ID', async () => {
  const bytes = encode(ManifestContent.Deletes, [entry({
    content: FileContent.EqualityDeletes,
    format: 'AVRO',
    equalityIds: [1],
    firstRowId: 3n,
  })]);
  await assert.rejects(
    readJavaPreviewParquetManifest(bytes, {
      ...descriptor,
      content: ManifestContent.Deletes,
    }, spec),
    /delete file cannot have a first row ID/,
  );
});
