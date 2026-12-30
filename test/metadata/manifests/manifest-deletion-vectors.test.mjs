import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  encodeManifest,
  EntryStatus,
  FileContent,
  readManifest,
} from '../../../dist/entrypoints/manifests.js';
import {
  decodeInternalAvro, encodeAvro,
} from '../../../dist/avro/container/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const spec = { 'spec-id': 0, fields: [] };
const options = { schema, spec, version: 3, content: 1 };
const descriptor = {
  partitionSpecId: 0,
  content: 1,
  snapshotId: 2n,
  sequenceNumber: 2n,
  firstRowId: null,
};
const vector = {
  file: {
    path: 'file:///warehouse/delete.puffin',
    format: 'PUFFIN',
    content: FileContent.PositionDeletes,
    partition: {},
    recordCount: 1n,
    fileSize: 256n,
    contentOffset: 4n,
    contentSize: 32n,
    referencedDataFile: 'file:///warehouse/target.parquet',
  },
  status: EntryStatus.Added,
  snapshotId: 2n,
  dataSequenceNumber: null,
  fileSequenceNumber: null,
};

test(
  'rejects a malformed deletion vector in manifest readers and writers',
  () => {
    const bytes = encodeManifest(options, [vector]);
    assert.equal(
      Array.from(readManifest(bytes, descriptor, spec))[0].file
        .referencedDataFile,
      vector.file.referencedDataFile,
    );

    const { records, metadata, schema: avroSchema } = decodeInternalAvro(bytes);
    const [record] = records;
    const headers = {
      'format-version': metadata['format-version'].toString(),
      'partition-spec-id': '0',
    };
    for (const [property, wireField, replacement, message] of [
      [
        'referencedDataFile',
        'referenced_data_file',
        null,
        /missing its referenced data file/,
      ],
      [
        'contentOffset',
        'content_offset',
        null,
        /Invalid deletion vector range/,
      ],
      [
        'contentSize',
        'content_size_in_bytes',
        256n,
        /Invalid deletion vector range/,
      ],
    ]) {
      const malformed = encodeAvro(
        avroSchema,
        [
          {
            ...record,
            data_file: { ...record.data_file, [wireField]: replacement },
          },
        ],
        headers,
      );
      assert.throws(
        () => Array.from(readManifest(malformed, descriptor, spec)),
        message,
      );
      assert.throws(
        () =>
          encodeManifest(options, [
            { ...vector, file: { ...vector.file, [property]: replacement } },
          ]),
        message,
      );
    }
    assert.throws(
      () => encodeManifest({ ...options, version: 2 }, [vector]),
      /requires version 3/,
    );
  },
);

test('requires deletion vectors and inherited row IDs for new v3 entries', () => {
  const legacy = {
    path: 'file:///warehouse/delete.parquet',
    format: 'PARQUET',
    content: FileContent.PositionDeletes,
    partition: {},
    recordCount: 1n,
    fileSize: 128n,
  };
  const entry = { ...vector, file: legacy };
  assert.throws(
    () => encodeManifest(options, [entry]),
    /New position deletes require a deletion vector/,
  );
  const current = {
    ...entry, dataSequenceNumber: 2n, fileSequenceNumber: 2n,
  };
  for (const context of [options, { ...options, sequenceNumber: 2n }]) {
    assert.throws(
      () => encodeManifest(context, [current]),
      /New position deletes require a deletion vector/,
    );
  }
  assert.doesNotThrow(() =>
    encodeManifest({ ...options, version: 2 }, [entry]));
  const retained = {
    ...entry,
    status: EntryStatus.Existing,
    snapshotId: 1n,
    dataSequenceNumber: 1n,
    fileSequenceNumber: 1n,
  };
  const [deletion] = readManifest(
    encodeManifest(options, [retained]), descriptor, spec,
  );
  assert.equal(deletion.file.path, legacy.path);

  const dataOptions = { ...options, content: 0 };
  const file = { ...legacy, content: FileContent.Data, firstRowId: 54n };
  assert.throws(
    () => encodeManifest(dataOptions, [{ ...entry, file }]),
    /New data files must inherit their first row ID/,
  );
  for (const context of [dataOptions, { ...dataOptions, sequenceNumber: 2n }]) {
    assert.throws(
      () => encodeManifest(context, [{ ...current, file }]),
      /New data files must inherit their first row ID/,
    );
  }
  const historical = { ...retained, status: EntryStatus.Added };
  const [historicalDelete] = readManifest(
    encodeManifest({ ...options, sequenceNumber: 2n }, [historical]),
    descriptor,
    spec,
  );
  assert.equal(historicalDelete.status, EntryStatus.Added);
  assert.equal(historicalDelete.fileSequenceNumber, 1n);
  const [historicalData] = readManifest(
    encodeManifest({ ...dataOptions, sequenceNumber: 2n }, [
      { ...historical, file },
    ]),
    { ...descriptor, content: 0, firstRowId: 60n },
    spec,
  );
  assert.equal(historicalData.status, EntryStatus.Added);
  assert.equal(historicalData.file.firstRowId, 54n);
  const [data] = readManifest(
    encodeManifest(dataOptions, [{ ...retained, file }]),
    { ...descriptor, content: 0, firstRowId: 60n },
    spec,
  );
  assert.equal(data.file.firstRowId, 54n);
});
