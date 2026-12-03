import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  encodeManifest,
  EntryStatus,
  FileContent,
  ManifestContent,
} from '../../dist/entrypoints/manifests.js';
import { filterManifestBounds } from
  '../../dist/manifests/avro/manifest-bounds.js';
import {
  manifestField,
  manifestMetricFields,
} from '../../dist/manifests/wire.js';
import { readManifestWithSelectedMetrics } from
  '../../dist/manifests/avro/read-entries.js';
import { encodeSingleValue } from '../../dist/metrics/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const spec = { 'spec-id': 0, fields: [] };

function entry(
  index, lower, upper, status = EntryStatus.Added, fileFields = {},
) {
  return {
    status,
    snapshotId: 1n,
    dataSequenceNumber: 1n,
    fileSequenceNumber: 1n,
    file: {
      content: FileContent.Data,
      format: 'PARQUET',
      path: `file:///data-${index}.parquet`,
      partition: {},
      recordCount: 2n,
      fileSize: 128n,
      lowerBounds: new Map([[1, encodeSingleValue('int', lower)]]),
      upperBounds: new Map([[1, encodeSingleValue('int', upper)]]),
      ...fileFields,
    },
  };
}

function manifestBytes(entries, version = 2) {
  return encodeManifest({
    version, schema, spec, content: ManifestContent.Data,
  }, entries);
}

function descriptor(bytes, firstRowId = null) {
  return {
    path: 'file:///manifest.avro',
    length: BigInt(bytes.length),
    partitionSpecId: 0,
    content: ManifestContent.Data,
    sequenceNumber: 1n,
    minSequenceNumber: 1n,
    snapshotId: 1n,
    addedFilesCount: 1,
    existingFilesCount: 0,
    deletedFilesCount: 0,
    addedRowsCount: 2n,
    existingRowsCount: 0n,
    deletedRowsCount: 0n,
    partitions: null,
    keyMetadata: null,
    firstRowId,
  };
}

function readRange(bytes, manifest, range, onSkipped) {
  return [...readManifestWithSelectedMetrics(
    bytes,
    manifest,
    spec,
    new Set([1]),
    undefined,
    range,
    onSkipped,
  )];
}

test('filters v2 manifest entries with disjoint integer bounds', () => {
  const bytes = manifestBytes([entry(1, 10, 20)]);
  const skipped = [];
  assert.deepEqual(
    readRange(bytes, descriptor(bytes), { id: 1, lower: 0, upper: 5 },
      () => skipped.push(true)),
    [],
  );
  assert.deepEqual(skipped, [true]);
  assert.deepEqual(
    readRange(bytes, descriptor(bytes), { id: 1, lower: 0, upper: 5 }),
    [],
  );
});

test('keeps long runs and resumes manifest-bound checks after a pause', () => {
  const entries = [
    ...Array.from({ length: 72 }, (_, index) => entry(index, 1, 4)),
    entry(72, 10, 20),
  ];
  const bytes = manifestBytes(entries);
  const skipped = [];
  const kept = readRange(
    bytes,
    descriptor(bytes),
    { id: 1, lower: 0, upper: 5 },
    () => skipped.push(true),
  );

  assert.equal(kept.length, 72);
  assert.deepEqual(skipped, [true]);
});

test('inherits v3 row IDs from excluded entries', () => {
  const bytes = manifestBytes([entry(1, 10, 20), entry(2, 1, 4)], 3);
  const skipped = [];
  const kept = readRange(
    bytes,
    descriptor(bytes, 100n),
    { id: 1, lower: 0, upper: 5 },
    () => skipped.push(true),
  );

  assert.deepEqual(skipped, [true]);
  assert.equal(kept.length, 1);
  assert.equal(kept[0]?.file.firstRowId, 102n);

  const explicit = manifestBytes([
    entry(3, 1, 4, EntryStatus.Existing, { firstRowId: 80n }),
  ], 3);
  const explicitRows = readRange(
    explicit,
    descriptor(explicit, 80n),
    { id: 1, lower: 0, upper: 5 },
  );
  assert.equal(explicitRows[0]?.file.firstRowId, 80n);
});

test('keeps unfilterable entries and decodes split offsets', () => {
  const bytes = manifestBytes([
    entry(1, 1, 4, EntryStatus.Existing, { splitOffsets: [1n, 4n] }),
    entry(2, 1, 4, EntryStatus.Deleted),
    entry(3, 1, 4, EntryStatus.Added, {
      lowerBounds: new Map(), upperBounds: new Map(),
    }),
    entry(4, 1, 4, EntryStatus.Added, {
      lowerBounds: new Map([[1, Buffer.from([1])]]),
    }),
  ]);
  const kept = readRange(
    bytes, descriptor(bytes), { id: 1, lower: 0, upper: 5 },
  );

  assert.deepEqual(kept.map((value) => value.status), [
    EntryStatus.Existing,
    EntryStatus.Deleted,
    EntryStatus.Added,
    EntryStatus.Added,
  ]);
});

test('passes through manifest schemas that cannot be safely filtered', () => {
  const decoder = { type: {} };
  const range = { id: 1, lower: 0, upper: 1 };
  const schemaFor = (version, schema) => ({
    metadata: { 'format-version': Buffer.from(version) },
    schema,
    type: {},
  });
  const record = (...fields) => ({ type: 'record', fields });
  const field = (id, type) => ({ name: `field_${id}`, 'field-id': id, type });
  const baseFileFields = [
    field(manifestField.filePath, 'string'),
    field(manifestField.fileFormat, 'string'),
    field(manifestField.partition, record()),
    field(manifestField.recordCount, 'long'),
    field(manifestField.fileSize, 'long'),
  ];
  const entrySchema = (fileFields) => record(
    field(manifestField.status, 'int'),
    field(manifestField.dataFile, record(...fileFields)),
  );
  const malformedFileFields = [
    field(manifestField.content, 'string'),
    field(manifestField.filePath, 'int'),
    field(manifestField.fileFormat, 'int'),
    field(manifestField.partition, record(field(999, 'int'))),
    field(manifestField.recordCount, 'int'),
    field(manifestField.fileSize, 'int'),
    field(manifestField.firstRowId, ['null', 'int']),
    field(manifestField.firstRowId, ['long', 'int']),
    field(manifestField.firstRowId, ['null', 'long', 'int']),
    field(manifestField.contentOffset, ['null', 'int']),
    field(manifestField.contentSize, ['null', 'int']),
    field(manifestField.sortOrderId, ['null', 'long']),
    field(manifestField.keyMetadata, ['null', 'string']),
    field(manifestField.referencedDataFile, ['null', 'bytes']),
    field(manifestField.splitOffsets, [
      'null', { type: 'array', items: 'int' },
    ]),
    field(manifestField.equalityIds, [
      'null', { type: 'array', items: 'long' },
    ]),
    field(manifestMetricFields.find((metric) => metric[0] === 'lowerBounds')[2],
      ['null', 'bytes']),
    field(999, 'string'),
  ];
  const cases = [
    schemaFor('3', 'primitive'),
    schemaFor('1', record()),
    schemaFor('2', record()),
    schemaFor('3', ['null', 'long']),
    schemaFor('3', { type: 'record' }),
    schemaFor('3', record()),
    schemaFor('3', record({ type: 'int' })),
    schemaFor('3', record(field(manifestField.status, 'int'),
      field(manifestField.status, 'int'))),
    schemaFor('3', record(field(manifestField.status, 'string'))),
    schemaFor('3', record(
      field(manifestField.status, 'int'),
      field(manifestField.dataFile, 'int'),
    )),
    ...malformedFileFields.map((extra) => schemaFor('3', entrySchema([
      ...baseFileFields, extra,
    ]))),
  ];

  for (const [index, header] of cases.entries()) {
    const inherit = index === 2 ? () => 1n : undefined;
    assert.equal(
      filterManifestBounds(header, decoder, range, undefined, inherit),
      decoder,
    );
  }
});

test('binds non-nullable manifest extension fields and reuses schema checks', () => {
  const record = (...fields) => ({ type: 'record', fields });
  const field = (id, type) => ({ name: `field_${id}`, 'field-id': id, type });
  const file = record(
    field(manifestField.filePath, 'string'),
    field(manifestField.fileFormat, 'string'),
    field(manifestField.partition, record()),
    field(manifestField.recordCount, 'long'),
    field(manifestField.fileSize, 'long'),
    field(manifestField.firstRowId, 'long'),
    field(manifestField.contentOffset, 'long'),
    field(manifestField.contentSize, 'long'),
    field(manifestField.sortOrderId, 'int'),
    field(manifestField.keyMetadata, 'bytes'),
    field(manifestField.referencedDataFile, 'string'),
    field(manifestField.splitOffsets, { type: 'array', items: 'long' }),
    field(manifestField.equalityIds, { type: 'array', items: 'int' }),
  );
  const fields = [
    field(manifestField.status, 'int'),
    field(manifestField.dataFile, file),
  ];
  let schemaFieldReads = 0;
  const schema = { type: 'record' };
  Object.defineProperty(schema, 'fields', {
    get() {
      schemaFieldReads++;
      return fields;
    },
  });
  const type = { createFilteringReader: (filter) => filter };
  const header = {
    metadata: { 'format-version': Buffer.from('3') }, schema, type,
  };
  const range = { id: 1, lower: 0, upper: 1 };
  const filtered = filterManifestBounds(header, undefined, range, undefined);
  const readsAfterBinding = schemaFieldReads;

  assert.equal(filtered?.type, type);
  assert.equal(typeof filtered?.resolver, 'function');
  assert.equal(typeof filterManifestBounds(
    header, undefined, range, undefined,
  )?.resolver, 'function');
  assert.equal(schemaFieldReads, readsAfterBinding);
});
