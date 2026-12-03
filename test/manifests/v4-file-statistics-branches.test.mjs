import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from '../../dist/index.js';
import { encodeGeospatialBound } from '../../dist/geospatial/metrics.js';
import { encodeSingleValue } from '../../dist/metrics/index.js';
import {
  applyV4FileStatistics,
  V4FileStatistics,
  v4LeafBounds,
} from '../../dist/manifests/v4/file-statistics.js';
import { TrackedContent, trackingStatus } from '../../dist/manifests/wire.js';
import { encodeVariant } from '../../dist/variant/index.js';

const unsupportedId = 13_000_000;
const fields = [
  { id: 1, name: 'id', type: 'int', required: false },
  { id: 2, name: 'required', type: 'int', required: true },
  { id: 3, name: 'score', type: 'double', required: false },
  { id: 4, name: 'label', type: 'string', required: false },
  { id: 5, name: 'payload', type: 'variant', required: false },
  { id: 6, name: 'shape', type: 'geometry', required: false },
  { id: 7, name: 'bad-int', type: 'int', required: false },
  { id: 8, name: 'bad-shape', type: 'geometry', required: false },
  { id: 9, name: 'shape-z', type: 'geometry', required: false },
  { id: 10, name: 'bad-coordinate', type: 'geometry', required: false },
  { id: 11, name: 'shape-m', type: 'geometry', required: false },
  {
    id: 14,
    name: 'nested',
    type: { type: 'struct', fields: [] },
    required: false,
  },
  { id: 16, name: 'wide-id', type: 'long', required: false },
  { id: unsupportedId, name: 'unsupported', type: 'long', required: false },
];

function tableMetadata() {
  const metadata = createMetadata('file:///table', {
    type: 'struct',
    'schema-id': 0,
    fields,
  }, { formatVersion: 4 });
  metadata['stats-fields'] = [
    { 'field-id': 15, type: 'expr-value', 'data-type': 'long' },
    {
      'field-id': unsupportedId,
      type: 'expr-value',
      'data-type': 'long',
    },
  ];
  return metadata;
}

function manifestInfo(rows = 1n) {
  return {
    formatVersion: 4,
    addedFilesCount: 1,
    existingFilesCount: 0,
    modifiedFilesCount: 0,
    deletedFilesCount: 0,
    replacedFilesCount: 0,
    addedRowsCount: rows,
    existingRowsCount: 0n,
    modifiedRowsCount: 0n,
    deletedRowsCount: 0n,
    replacedRowsCount: 0n,
    minSequenceNumber: 0n,
  };
}

function trackedFile(contentStats, options = {}) {
  return {
    contentType: TrackedContent.Data,
    tracking: { status: trackingStatus.Added },
    location: 'file:///data.parquet',
    fileFormat: 'PARQUET',
    fileSize: 1n,
    recordCount: 1n,
    contentStats,
    tightStats: true,
    manifestInfo: manifestInfo(),
    ...options,
  };
}

function coordinates(...values) {
  const bytes = Buffer.alloc(values.length * 8);
  values.forEach((value, index) => bytes.writeDoubleLE(value, index * 8));
  return bytes;
}

test('applies scalar, variant, and geospatial v4 statistics', () => {
  const variant = encodeVariant({ value: 2n });
  const file = {};
  applyV4FileStatistics(file, undefined);
  applyV4FileStatistics(file, new Map([
    [1, {
      valueCount: 4n,
      nullCount: 1n,
      nanCount: 2n,
      totalBytes: 16n,
      boundType: 'int',
      lowerBound: 2,
      upperBound: 8,
    }],
    [5, {
      boundType: 'variant',
      lowerBound: variant,
      upperBound: variant,
    }],
    [6, {
      boundType: 'geometry',
      lowerBound: { x: 1, y: 2, z: 3, m: 4 },
      upperBound: { x: 5, y: 6 },
    }],
    [7, {
      boundType: 'geometry',
      lowerBound: { x: 1 },
      upperBound: { x: '5', y: 6 },
    }],
    [8, {
      boundType: 'geometry',
      lowerBound: { y: 2 },
      upperBound: { x: 5, y: '6' },
    }],
    [9, {
      boundType: 'geometry',
      lowerBound: { x: 1, y: 2, z: '3', m: null },
      upperBound: { x: 5, y: 6 },
    }],
    [10, { boundType: 'int', lowerBound: null, upperBound: 8 }],
    [11, { boundType: undefined, lowerBound: 2, upperBound: 8 }],
  ]));

  assert.equal(file.valueCounts.get(1), 4n);
  assert.equal(file.nullCounts.get(1), 1n);
  assert.equal(file.nanCounts.get(1), 2n);
  assert.equal(file.totalBytes.get(1), 16n);
  assert.deepEqual(file.lowerBounds.get(1), encodeSingleValue('int', 2));
  assert.deepEqual(file.lowerBounds.get(5), Buffer.concat([
    variant.metadata,
    variant.value,
  ]));
  assert.equal(file.lowerBounds.get(6).byteLength, 32);
  assert.equal(file.upperBounds.get(6).byteLength, 16);
  assert.equal(file.lowerBounds.has(7), false);
  assert.equal(file.upperBounds.has(8), false);
  assert.equal(file.lowerBounds.get(9).byteLength, 16);
  assert.equal(file.lowerBounds.has(10), false);
  assert.equal(file.lowerBounds.has(11), false);
  assert.equal(encodeGeospatialBound(1, 2).byteLength, 16);
});

test('builds leaf bounds only from complete, ordered primitive metrics', () => {
  const statistics = new V4FileStatistics(tableMetadata());
  const valid = trackedFile(new Map([
    [1, { lowerBound: 4, upperBound: 7 }],
    [2, { lowerBound: 1, upperBound: 3 }],
    [3, { lowerBound: 1, upperBound: 3 }],
    [4, { lowerBound: 'a', upperBound: 'z' }],
    [5, { lowerBound: 1, upperBound: 3 }],
    [14, { lowerBound: 1, upperBound: 3 }],
    [15, { lowerBound: 1, upperBound: 3 }],
    [99, { lowerBound: 1, upperBound: 3 }],
  ]));
  const later = trackedFile(new Map([
    [1, { lowerBound: 2, upperBound: 9 }],
    [2, { lowerBound: 2, upperBound: undefined }],
    [3, { lowerBound: 2 }],
    [4, { lowerBound: 'b', upperBound: 'y' }],
  ]));

  assert.equal(statistics.tightLeafBounds([]), undefined);
  assert.equal(
    statistics.tightLeafBounds([trackedFile(new Map(), { tightStats: false })]),
    undefined,
  );
  assert.equal(statistics.tightLeafBounds([trackedFile(new Map(), {
    tracking: { status: trackingStatus.Deleted },
  })]), undefined);
  assert.equal(statistics.tightLeafBounds([trackedFile(new Map())]), undefined);

  const merged = statistics.tightLeafBounds([valid, later]);
  assert.equal(merged.get(1).lowerBound, 2);
  assert.equal(merged.get(1).upperBound, 9);
  assert.deepEqual([...merged.keys()].sort((a, b) => a - b), [1, 4]);

  const incomplete = trackedFile(new Map([
    [1, { lowerBound: null, upperBound: 2 }],
    [2, { lowerBound: 1, upperBound: null }],
    [14, { lowerBound: 1, upperBound: 2 }],
    [15, { lowerBound: 1, upperBound: 2 }],
    [99, { lowerBound: 1, upperBound: 2 }],
  ]));
  assert.equal(statistics.tightLeafBounds([incomplete]), undefined);

  const withColumns = trackedFile(new Map([[1, {
    lowerBound: 1,
    upperBound: 2,
  }]]), { columnFiles: [{ location: 'file:///column.parquet' }] });
  assert.equal(v4LeafBounds(withColumns), undefined);
  assert.equal(v4LeafBounds(trackedFile(new Map([[1, {
    lowerBound: 1,
    upperBound: 2,
  }]]), { manifestInfo: manifestInfo(0n) })), undefined);
  assert.equal(v4LeafBounds(trackedFile(new Map())), undefined);
  assert.equal(v4LeafBounds(trackedFile(new Map([[1, {
    boundType: 'int',
    lowerBound: 5,
    upperBound: 2,
  }]]))), undefined);
  assert.equal(v4LeafBounds(trackedFile(new Map([[1, {
    lowerBound: 1,
    upperBound: 2,
  }]]), { manifestInfo: undefined })), undefined);
  assert.equal(v4LeafBounds(trackedFile(new Map([[1, {
    lowerBound: 1,
    upperBound: 2,
  }]]), { tightStats: false })), undefined);

  const leaf = v4LeafBounds(trackedFile(new Map([
    [1, { boundType: 'int', lowerBound: 1, upperBound: 2 }],
    [2, { boundType: 'int', lowerBound: null, upperBound: 3 }],
    [3, { boundType: 'double', lowerBound: Number.NaN, upperBound: 3 }],
    [4, { boundType: 'string', lowerBound: 'a', upperBound: Number.NaN }],
    [5, { lowerBound: 1, upperBound: 3 }],
    [14, { lowerBound: 1, upperBound: 3 }],
    [99, { lowerBound: 1, upperBound: 3 }],
  ])));
  assert.deepEqual([...leaf.lowerBounds.keys()], [1]);
});

test('round-trips supported metrics and rejects unavailable bounds', () => {
  const statistics = new V4FileStatistics(tableMetadata());
  const file = {
    valueCounts: new Map([[1, 3n], [2, 4n], [unsupportedId, 1n], [99, 1n],
      [15, 2n]]),
    nullCounts: new Map([[1, 0n], [2, 1n]]),
    nanCounts: new Map([[1, 1n], [3, 0n], [4, 1n]]),
    totalBytes: new Map([[4, 12n]]),
    lowerBounds: new Map([
      [1, encodeSingleValue('int', 1)],
      [4, Buffer.from('a')],
      [5, Buffer.concat([encodeVariant('value').metadata,
        encodeVariant('value').value])],
      [6, coordinates(1, 2)],
      [7, Uint8Array.of(1)],
      [8, coordinates(1)],
      [9, coordinates(1, 2, 3)],
      [10, coordinates(Number.NaN, 2)],
      [11, coordinates(1, 2, 3, 4)],
      [14, encodeSingleValue('int', 1)],
    ]),
    upperBounds: new Map([
      [1, encodeSingleValue('int', 8)],
      [4, Buffer.from('z')],
      [5, Buffer.concat([encodeVariant('value').metadata,
        encodeVariant('value').value])],
      [6, coordinates(5, 6)],
      [9, coordinates(5, 6, 7)],
      [10, coordinates(8, 9)],
      [11, coordinates(5, 6, 7, 8)],
    ]),
  };
  const metrics = statistics.forFile(file);
  assert.equal(metrics.get(1).lowerBound, 1);
  assert.equal(metrics.get(1).nanCount, undefined);
  assert.equal(metrics.get(2).nullCount, undefined);
  assert.equal(metrics.get(3).nanCount, 0n);
  assert.equal(metrics.get(4).totalBytes, 12n);
  assert.deepEqual(metrics.get(5).lowerBound, encodeVariant('value'));
  assert.deepEqual(metrics.get(6).lowerBound, {
    x: 1, y: 2, z: null, m: null,
  });
  assert.deepEqual(metrics.get(9).lowerBound, {
    x: 1, y: 2, z: 3, m: null,
  });
  assert.equal(metrics.has(7), false);
  assert.equal(metrics.has(8), false);
  assert.equal(metrics.get(10).lowerBound, undefined);
  assert.deepEqual(metrics.get(10).upperBound, {
    x: 8, y: 9, z: null, m: null,
  });
  assert.deepEqual(metrics.get(11).upperBound, {
    x: 5, y: 6, z: 7, m: 8,
  });
  assert.equal(metrics.has(14), false);
  assert.equal(metrics.has(unsupportedId), false);
  assert.equal(metrics.has(99), false);
  assert.equal(statistics.forFile({}), undefined);
  assert.deepEqual(
    statistics.schema([
      { contentStats: new Map([[1, {}], [15, {}], [99, {}]]) },
      {},
    ]).map((field) => field.id),
    [1, 15],
  );
  assert.equal(statistics.overlayLayout().has(15), true);
  assert.equal(statistics.overlayLayout().has(unsupportedId), false);
});

test('retains compatible counts and reports derived manifest fields', () => {
  const statistics = new V4FileStatistics(tableMetadata());
  const withoutStatsFields = tableMetadata();
  delete withoutStatsFields['stats-fields'];
  assert.equal(
    new V4FileStatistics(withoutStatsFields).hasDerivedManifestMetrics(),
    false,
  );
  assert.equal(statistics.retainedManifestMetrics(undefined), undefined);
  assert.equal(statistics.retainedManifestMetrics(new Map()), undefined);
  assert.equal(statistics.hasDerivedManifestMetrics(undefined), false);
  assert.equal(statistics.hasDerivedManifestMetrics(new Map()), false);
  assert.equal(statistics.hasDerivedManifestMetrics(new Map([[15, {}]])), true);
  assert.equal(statistics.hasDerivedManifestMetrics(new Map([[1, {}]])), false);

  const sameType = { boundType: 'int', lowerBound: 1, upperBound: 3 };
  const retained = statistics.retainedManifestMetrics(new Map([
    [1, sameType],
    [16, { boundType: 'int', lowerBound: 1, upperBound: 3,
      valueCount: 4n }],
    [2, { boundType: 'string', lowerBound: 'a', upperBound: 'z',
      valueCount: 5n }],
    [3, { boundType: undefined, lowerBound: 1, upperBound: 3,
      valueCount: 6n }],
    [99, { boundType: 'int', lowerBound: 1, upperBound: 3 }],
  ]));
  assert.equal(retained.get(1), sameType);
  assert.equal(retained.get(16).valueCount, 4n);
  assert.equal(retained.get(16).lowerBound, 1n);
  assert.deepEqual(retained.get(2), { valueCount: 5n });
  assert.deepEqual(retained.get(3), { valueCount: 6n });
  assert.equal(retained.has(99), false);
  assert.equal(statistics.retainedManifestMetrics(new Map([[99, {}]])),
    undefined);
});
