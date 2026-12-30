import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';
import { FileContent } from '../../../dist/entrypoints/manifests.js';
import {
  projectTaskStats,
  wireTasks,
} from '../../../dist/catalog/server/rest/scan/serialization.js';

const schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

function setup() {
  const metadata = buildInitialMetadata('file:///warehouse/events', schema, {
    formatVersion: 2,
    now: 1,
    partitionSpec: {
      'spec-id': 0,
      fields: [{
        name: 'partition_id',
        'field-id': 1000,
        transform: 'identity',
        'source-id': 1,
      }],
    },
  }).metadata;
  const dataFile = {
    path: 'file:///warehouse/events/data.parquet',
    format: 'PARQUET',
    content: FileContent.Data,
    partition: { partition_id: 5n },
    recordCount: 3n,
    fileSize: 64n,
    columnSizes: new Map([[1, 24n]]),
    valueCounts: new Map([[1, 3n], [2, 0n]]),
    nullCounts: new Map([[1, 0n]]),
    nanCounts: new Map([[1, 0n]]),
    totalBytes: new Map([[1, 12n], [2, 15n], [3, 9n]]),
    lowerBounds: new Map([[1, Uint8Array.of(0, 255)]]),
    upperBounds: new Map([[1, Uint8Array.of(4, 5)]]),
    keyMetadata: Uint8Array.of(6, 7),
    splitOffsets: [0n, 32n],
    equalityIds: [1],
    sortOrderId: 0,
    firstRowId: 8n,
    referencedDataFile: 'file:///warehouse/events/source.parquet',
    contentOffset: 2n,
    contentSize: 10n,
    columnFiles: [{
      location: 'file:///warehouse/events/columns.parquet',
      fileFormat: 'PARQUET',
      fieldIds: [1],
      fileSize: 20n,
      keyMetadata: Uint8Array.of(8),
    }],
  };
  const deleteFile = {
    path: 'file:///warehouse/events/deletes.puffin',
    format: 'PUFFIN',
    content: FileContent.PositionDeletes,
    partition: { partition_id: 5n },
    recordCount: 1n,
    fileSize: 32n,
    columnSizes: new Map([[2, 10n]]),
    valueCounts: new Map([[2, 1n]]),
    nullCounts: new Map([[2, 0n]]),
    nanCounts: new Map([[2, 0n]]),
    totalBytes: new Map([[2, 10n]]),
    lowerBounds: new Map([[2, Uint8Array.of(1)]]),
    upperBounds: new Map([[2, Uint8Array.of(2)]]),
    referencedDataFile: dataFile.path,
    contentOffset: 4n,
    contentSize: 12n,
  };
  const task = {
    file: dataFile,
    specId: 0,
    snapshotId: 2n,
    dataSequenceNumber: 2n,
    fileSequenceNumber: 3n,
    range: { start: 8n, length: 16n },
    deletes: [{
      file: deleteFile,
      specId: 0,
      dataSequenceNumber: 1n,
      fileSequenceNumber: null,
    }],
  };
  return { metadata, dataFile, deleteFile, task };
}

test(
  'wireTasks encodes metrics, file details, paths, and shared deletes',
  () => {
  const { metadata, task, deleteFile } = setup();
  const result = wireTasks(
    metadata,
    schema,
    [task, { ...task, file: { ...task.file, path:
      'file:///warehouse/events/second.parquet' } }],
    true,
    true,
  );
  assert.equal(result['delete-files'].length, 1);
  assert.equal(result['delete-files'][0]['file-path'], 'deletes.puffin');
  assert.equal(
    result['delete-files'][0]['referenced-data-file'],
    'data.parquet',
  );
  assert.equal(result['file-scan-tasks'][0].start, 8n);
  assert.equal(result['file-scan-tasks'][0].length, 16n);
  assert.deepEqual(result['file-scan-tasks'][0]['delete-file-references'], [0]);
  assert.deepEqual(result['file-scan-tasks'][1]['delete-file-references'], [0]);

  const file = result['file-scan-tasks'][0]['data-file'];
  assert.equal(file['file-path'], 'data.parquet');
  assert.equal(file.content, 'data');
  assert.deepEqual(file.partition, { '1000': 5n });
  assert.deepEqual(file['column-sizes'], { keys: [1], values: [24n] });
  assert.deepEqual(file['value-counts'], {
    keys: [1, 2], values: [3n, 0n],
  });
  assert.deepEqual(file['lower-bounds'], { keys: [1], values: ['00ff'] });
  assert.deepEqual(file['upper-bounds'], { keys: [1], values: ['0405'] });
  assert.deepEqual(file['content-stats'], {
    '1': { 'avg-value-size-in-bytes': 4 },
  });
  assert.equal(file['key-metadata'], '0607');
  assert.deepEqual(file['split-offsets'], [0n, 32n]);
  assert.deepEqual(file['equality-ids'], [1]);
  assert.equal(file['sort-order-id'], 0);
  assert.equal(file['first-row-id'], 8n);
  assert.equal(file['referenced-data-file'], 'source.parquet');
  assert.equal(file['content-offset'], 2n);
  assert.equal(file['content-size-in-bytes'], 10n);
  assert.equal(file['column-files'][0].location, 'columns.parquet');
  assert.equal(file['column-files'][0]['key-metadata'], '08');
  assert.equal(deleteFile.fileSize, 32n);
  },
);

test(
  'wireTasks encodes full paths, empty ranges, and delete content types',
  () => {
  const { metadata, task } = setup();
  const taskWithoutRange = {
    ...task,
    range: undefined,
    deletes: [],
    file: { ...task.file, content: FileContent.EqualityDeletes },
  };
  const result = wireTasks(
    metadata,
    schema,
    [taskWithoutRange],
    true,
    false,
  );
  const [encoded] = result['file-scan-tasks'];
  assert.equal(encoded.start, 0n);
  assert.equal(encoded.length, task.file.fileSize);
  assert.equal(encoded['data-file']['file-path'], task.file.path);
  assert.equal(encoded['data-file'].content, 'equality-deletes');
  assert.equal(encoded['data-file']['file-sequence-number'], 3n);
  assert.equal(encoded['data-sequence-number'], 2n);
  assert.deepEqual(result['delete-files'], []);
  },
);

test(
  'wireTasks rejects invalid specs, content, and residuals',
  () => {
  const { metadata, task } = setup();
  assert.throws(
    () => wireTasks(metadata, schema, [{ ...task, specId: 9 }], true, false),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.throws(
    () => wireTasks(metadata, schema, [{
      ...task,
      file: { ...task.file, content: 9 },
    }], true, false),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.throws(
    () => wireTasks(metadata, schema, [{
      ...task,
      residual: { op: 'runtime', evaluate: () => true },
    }], true, false),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  },
);

test(
  'projectTaskStats filters data and delete metrics by field ID',
  () => {
  const { task } = setup();
  const projected = projectTaskStats(task, new Set([1]));
  for (const field of [
    'columnSizes', 'valueCounts', 'nullCounts', 'nanCounts', 'totalBytes',
    'lowerBounds', 'upperBounds',
  ]) {
    assert.deepEqual([...projected.file[field].keys()], [1]);
    assert.deepEqual([...projected.deletes[0].file[field].keys()], []);
  }
  const nullable = projectTaskStats({
    ...task,
    file: { ...task.file, columnSizes: null },
    deletes: [{ ...task.deletes[0], file: { ...task.deletes[0].file,
      columnSizes: null } }],
  }, new Set([1]));
  assert.equal(nullable.file.columnSizes, null);
  assert.equal(nullable.deletes[0].file.columnSizes, null);
  },
);

test('wireTasks encodes date partition values as ISO dates', () => {
  const dateSchema = {
    'schema-id': 0,
    type: 'struct',
    fields: [{ id: 1, name: 'event_date', required: true, type: 'date' }],
  };
  const metadata = buildInitialMetadata(
    'file:///warehouse/events',
    dateSchema,
    {
      formatVersion: 2,
      now: 1,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          name: 'event_day',
          'field-id': 1000,
          transform: 'day',
          'source-id': 1,
        }],
      },
    },
  ).metadata;
  const { task } = setup();
  const result = wireTasks(metadata, dateSchema, [{
    ...task,
    file: { ...task.file, partition: { event_day: 0 } },
  }], true, false);

  assert.deepEqual(
    result['file-scan-tasks'][0]['data-file'].partition,
    { '1000': '1970-01-01' },
  );
});
