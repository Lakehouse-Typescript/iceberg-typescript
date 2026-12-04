import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeSingleValue,
  encodeSingleValue,
} from '../../dist/metrics/bounds-values.js';
import {
  fileMetricsCollector,
  fileMetricsWriter,
  metricsColumns,
  rollingFileMetrics,
} from '../../dist/metrics/file-metrics.js';
import { FlatParquetRows } from '../../dist/parquet/write/column/flat-rows.js';
import { encodeVariant } from '../../dist/entrypoints/variant.js';

const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});
const schema = (fields) => ({ type: 'struct', 'schema-id': 0, fields });
const readSource = (row, path) =>
  path.reduce((value, item) => value?.[item.name], row);
const defaultMode = 'write.metadata.metrics.default';
const maxColumns = 'write.metadata.metrics.max-inferred-column-defaults';
const columnMode = (name) => 'write.metadata.metrics.column.' + name;
const parquetStats = (name) =>
  'write.parquet.stats-enabled.column.' + name;

test('metrics columns visit files, structs, lists, and maps', () => {
  const columns = metricsColumns(schema([
    field(1, 'id', 'int'),
    field(10, 'file', 'file'),
    field(20, 'details', {
      type: 'struct',
      fields: [field(21, 'name', 'string')],
    }),
    field(30, 'items', {
      type: 'list',
      'element-id': 31,
      element: 'long',
      'element-required': false,
    }),
    field(40, 'labels', {
      type: 'map',
      'key-id': 41,
      key: 'string',
      'value-id': 42,
      value: 'boolean',
      'value-required': true,
    }),
  ]));

  assert.deepEqual(
    columns.map(({ id, path, repeated }) => [
      id,
      path.map(({ name }) => name),
      repeated,
    ]),
    [
      [1, ['id'], false],
      [11, ['file', 'uri'], false],
      [12, ['file', 'offset'], false],
      [13, ['file', 'size'], false],
      [14, ['file', 'content_type'], false],
      [15, ['file', 'checksum'], false],
      [16, ['file', 'inline'], false],
      [21, ['details', 'name'], false],
      [31, ['items', 'element'], true],
      [41, ['labels', 'key'], true],
      [42, ['labels', 'value'], true],
    ],
  );
});

test('metrics modes handle limits, ordering, partitions, and field IDs', () => {
  const shape = schema([
    field(1, 'id', 'int'),
    field(2, 'sequence', 'long'),
    field(3, 'region', 'string'),
    field(4, 'ignored', 'unknown'),
  ]);

  const wide = rollingFileMetrics(shape, { [maxColumns]: '1' }, 'avro');
  wide.add({ id: 1, sequence: 2n, region: 'west', ignored: null });
  const wideResult = wide.finish(new Map([[1, 10n], [2, 20n]]));
  assert.deepEqual([...wideResult.valueCounts.keys()], [1]);
  assert.deepEqual(wideResult.columnSizes, new Map([[1, 10n]]));

  const invalidLimit = rollingFileMetrics(
    shape,
    { [maxColumns]: 'not-a-number' },
    'avro',
  );
  invalidLimit.add({ id: 1, sequence: 2n, region: 'west' });
  assert.deepEqual([...invalidLimit.finish().valueCounts.keys()], [1, 2, 3]);

  const oversizedLimit = rollingFileMetrics(
    shape,
    { [maxColumns]: '2147483648' },
    'avro',
  );
  oversizedLimit.add({ id: 1, sequence: 2n, region: 'west' });
  assert.deepEqual([...oversizedLimit.finish().valueCounts.keys()], [1, 2, 3]);

  const defaults = rollingFileMetrics(shape, undefined, 'avro');
  defaults.add({ id: 1, sequence: 2n, region: 'west' });
  assert.deepEqual([...defaults.finish().valueCounts.keys()], [1, 2, 3]);

  const repeated = rollingFileMetrics(schema([
    field(10, 'items', {
      type: 'list',
      'element-id': 11,
      element: 'long',
      'element-required': false,
    }),
  ]), { [defaultMode]: 'full' }, 'avro');
  assert.equal(repeated.finish().valueCounts, null);

  const ordered = rollingFileMetrics(
    shape,
    { [defaultMode]: 'counts' },
    'avro',
    { fields: [{ 'source-id': 2, transform: 'identity' }] },
    { fields: [{ 'source-id': 3, transform: 'truncate[2]' }] },
  );
  ordered.add({ id: 1, sequence: 2n, region: 'west' });
  const orderedResult = ordered.finish();
  assert.equal(orderedResult.lowerBounds.has(1), false);
  assert.equal(orderedResult.lowerBounds.has(2), true);
  assert.equal(orderedResult.lowerBounds.has(3), true);

  const selected = fileMetricsCollector(
    shape,
    { [defaultMode]: 'full', [columnMode('id')]: 'none' },
    new Set([1, 2]),
    readSource,
    { fields: [] },
  );
  selected.add({ id: 1, sequence: 2n, region: 'west' });
  const selectedResult = selected.finish(new Map([[1, 10n], [2, 20n]]));
  assert.deepEqual([...selectedResult.valueCounts.keys()], [2]);
  assert.deepEqual(selectedResult.columnSizes, new Map([[2, 20n]]));
});

test('Parquet statistics retain floating, variant, and spatial fields', () => {
  const shape = schema([
    field(1, 'count', 'int'),
    field(2, 'score', 'double'),
    field(3, 'payload', 'variant'),
    field(4, 'shape', 'geometry'),
  ]);
  const properties = {
    [defaultMode]: 'full',
    [parquetStats('count')]: 'false',
    [parquetStats('score')]: 'false',
    [parquetStats('payload')]: 'false',
    [parquetStats('shape')]: 'false',
  };
  const result = rollingFileMetrics(shape, properties, 'parquet').finish();

  assert.deepEqual([...result.valueCounts.keys()], [2, 3, 4]);
});

test('byte measurements include variable-width values and skip nulls', () => {
  const shape = schema([
    field(1, 'text', 'string'),
    field(2, 'bytes', 'binary'),
    field(3, 'payload', 'variant'),
    field(4, 'shape', 'geometry'),
  ]);
  const payload = encodeVariant({ status: 'ok' });
  const collector = rollingFileMetrics(
    shape,
    { [defaultMode]: 'counts' },
    'avro',
    undefined,
    undefined,
    true,
  );
  collector.add({
    text: 'é',
    bytes: Uint8Array.of(1, 2),
    payload,
    shape: Uint8Array.of(3, 4, 5),
  });
  collector.add({ text: null, bytes: null, payload: null, shape: null });
  const result = collector.finish(new Map([[1, 10n], [4, 40n], [99, 99n]]));

  assert.deepEqual(result.totalBytes, new Map([
    [1, 2n],
    [2, 2n],
    [3, BigInt(payload.metadata.length + payload.value.length)],
    [4, 3n],
  ]));
  assert.deepEqual(result.columnSizes, new Map([[1, 10n], [4, 40n]]));
});

test('writers support flat batches, merged metrics, and empty results', () => {
  const shape = schema([field(1, 'id', 'int', true)]);
  const flat = FlatParquetRows.forSchema(shape);
  assert.ok(flat);
  flat.push({ id: 4 }, false);
  const write = fileMetricsWriter(shape, { [defaultMode]: 'full' });
  const rowsResult = write([{ id: 6 }], null);
  assert.deepEqual(
    decodeSingleValue('int', rowsResult.lowerBounds.get(1)),
    6,
  );
  const flatResult = write(flat, null);
  assert.deepEqual([...flatResult.valueCounts], [[1, 1n]]);
  assert.deepEqual(decodeSingleValue('int', flatResult.lowerBounds.get(1)), 4);

  const known = new Map([[1, {
    nulls: 0n,
    nans: 0n,
    lower: encodeSingleValue('int', 2),
    upper: encodeSingleValue('int', 8),
  }]]);
  const merged = write([{ id: 5 }], new Map(), known);
  assert.deepEqual(decodeSingleValue('int', merged.lowerBounds.get(1)), 2);
  assert.deepEqual(decodeSingleValue('int', merged.upperBounds.get(1)), 8);
  assert.equal(merged.columnSizes, null);

  const empty = fileMetricsWriter(schema([]), {}, undefined, {
    measureBytes: true,
  })([], new Map());
  assert.equal(empty.valueCounts, null);
  assert.equal(empty.columnSizes, null);
  assert.equal(Object.hasOwn(empty, 'totalBytes'), false);
});
