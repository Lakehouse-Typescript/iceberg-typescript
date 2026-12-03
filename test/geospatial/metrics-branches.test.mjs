import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  encodeGeospatialBound,
  GeospatialMetrics,
} from '../../dist/geospatial/metrics.js';

function header(type) {
  const bytes = Buffer.alloc(5);
  bytes[0] = 1;
  bytes.writeUInt32LE(type, 1);
  return bytes;
}

function count(value) {
  const bytes = Buffer.alloc(4);
  bytes.writeUInt32LE(value);
  return bytes;
}

function ordinates(points) {
  const bytes = Buffer.alloc(points.length * 16);
  points.flat().forEach((value, index) =>
    bytes.writeDoubleLE(value, index * 8));
  return bytes;
}

function point(coordinates) {
  return Buffer.concat([header(1), ordinates([coordinates])]);
}

function line(points) {
  return Buffer.concat([header(2), count(points.length), ordinates(points)]);
}

function multiPoint(points) {
  return Buffer.concat([
    header(4),
    count(points.length),
    ...points.map(point),
  ]);
}

function polygon(points) {
  return Buffer.concat([
    header(3),
    count(1),
    count(points.length),
    ordinates(points),
  ]);
}

test('compresses longitude intervals while retaining their bounds', () => {
  const metrics = new GeospatialMetrics(true);
  const points = Array.from({ length: 65 }, (_, index) => [
    -160 + index * 5,
    0,
  ]);
  metrics.add(multiPoint(points));
  assert.deepEqual(metrics.box(), {
    xmin: -160,
    xmax: 160,
    ymin: 0,
    ymax: 0,
  });
});

test('keeps ordinary longitude gaps and omits bounds for empty lines', () => {
  const points = new GeospatialMetrics(true);
  points.add(multiPoint([[0, 1], [90, 1]]));
  assert.deepEqual(points.box(), {
    xmin: 0,
    xmax: 90,
    ymin: 1,
    ymax: 1,
  });

  const empty = new GeospatialMetrics(true);
  empty.add(line([]));
  assert.deepEqual(empty.parquetStatistics(), { geospatial_types: [2] });

  const unboundableEmpty = new GeospatialMetrics(true, 'KARNEY');
  unboundableEmpty.add(line([]));
  assert.equal(unboundableEmpty.usesWorldBounds, false);

  assert.equal(encodeGeospatialBound(1, 2, 3).byteLength, 24);
});

test('bounds pole, opposite-meridian, and wrapped edges', () => {
  const northern = new GeospatialMetrics(true);
  northern.add(line([[0, 20], [180, 10]]));
  assert.equal(northern.box()?.ymax, 90);

  const southern = new GeospatialMetrics(true);
  southern.add(line([[0, -20], [180, -10]]));
  assert.equal(southern.box()?.ymin, -90);

  const from180 = new GeospatialMetrics(true);
  from180.add(line([[180, 20], [0, 10]]));
  assert.equal(from180.box()?.ymax, 90);

  const level = new GeospatialMetrics(true);
  level.add(line([[0, -20], [180, 20]]));
  assert.equal(level.usesWorldBounds, true);

  const poleEndpoint = new GeospatialMetrics(true);
  poleEndpoint.add(line([[10, 20], [30, 90]]));
  assert.equal(poleEndpoint.box()?.ymax, 90);

  const wrapped = new GeospatialMetrics(true);
  wrapped.add(line([[-180, 30], [180, 30]]));
  const wrapBounds = wrapped.box();
  assert.equal(wrapBounds?.xmin, 180);
  assert.equal(wrapBounds?.xmax, -180);
  assert.ok((wrapBounds?.ymin ?? 0) < 30);
  assert.ok((wrapBounds?.ymax ?? 0) > 30);
});

test('uses world bounds for ambiguous and unboundable geography edges', () => {
  const antipodal = new GeospatialMetrics(true);
  antipodal.add(line([[0, 10], [180, -10]]));
  assert.equal(antipodal.usesWorldBounds, true);
  antipodal.add(line([[0, 0], [10, 10]]));
  assert.deepEqual(antipodal.box(), {
    xmin: -180,
    xmax: 180,
    ymin: -90,
    ymax: 90,
  });

  const nonFinite = new GeospatialMetrics(true);
  nonFinite.add(line([[Number.NaN, 10], [20, 20]]));
  assert.equal(nonFinite.usesWorldBounds, true);

  const unboundable = new GeospatialMetrics(true, 'KARNEY');
  unboundable.add(line([[0, 0], [10, 10]]));
  unboundable.add(line([[20, 20], [30, 30]]));
  assert.equal(unboundable.usesWorldBounds, true);
});

test('handles rings without pole crossings and ambiguous hemispheres', () => {
  const narrow = new GeospatialMetrics(true);
  narrow.add(polygon([[0, 10], [0, 20], [0, 15], [0, 10]]));
  assert.equal(narrow.usesWorldBounds, false);
  const bounds = narrow.box();
  assert.equal(bounds?.xmin, 0);
  assert.equal(bounds?.xmax, 0);
  assert.ok((bounds?.ymin ?? 0) < 10);
  assert.ok((bounds?.ymax ?? 0) > 20);

  const hemisphere = new GeospatialMetrics(true);
  hemisphere.add(polygon([
    [0, 0],
    [90, 30],
    [180, 0],
    [-90, -30],
    [0, 0],
  ]));
  assert.equal(hemisphere.usesWorldBounds, true);
  assert.deepEqual(hemisphere.box(), {
    xmin: -180,
    xmax: 180,
    ymin: -90,
    ymax: 90,
  });

  const nonFinite = new GeospatialMetrics(true, 'KARNEY', true);
  nonFinite.add(polygon([
    [0, 10],
    [90, Number.NaN],
    [180, 20],
    [0, 10],
  ]));
  assert.equal(nonFinite.usesWorldBounds, true);
});

test('stops collecting metrics after invalid WKB', () => {
  const metrics = new GeospatialMetrics(true);
  metrics.add(Buffer.of(1));
  metrics.add(point([0, 0]));
  assert.equal(metrics.valid, false);
  assert.equal(metrics.box(), undefined);
  assert.equal(metrics.parquetStatistics(), undefined);
});
