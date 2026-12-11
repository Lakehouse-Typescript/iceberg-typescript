import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  geoJSONToWkb,
  wkbToGeoJSON,
} from '../../dist/index.js';

test('round-trips standard XY and XYZ GeoJSON geometries', () => {
  const geometries = [
    { type: 'Point', coordinates: [-73.98, 40.75] },
    { type: 'Point', coordinates: [1, 2, 3] },
    { type: 'Point', coordinates: [] },
    { type: 'LineString', coordinates: [[0, 1], [2, 3]] },
    {
      type: 'Polygon',
      coordinates: [
        [[0, 0], [4, 0], [4, 4], [0, 0]],
        [[1, 1], [2, 1], [2, 2], [1, 1]],
      ],
    },
    { type: 'MultiPoint', coordinates: [[0, 1], [2, 3]] },
    {
      type: 'MultiLineString',
      coordinates: [[[0, 1], [2, 3]], []],
    },
    {
      type: 'MultiPolygon',
      coordinates: [[[[0, 0], [1, 0], [1, 1], [0, 0]]], []],
    },
    {
      type: 'GeometryCollection',
      geometries: [
        { type: 'Point', coordinates: [1, 2, 3] },
        { type: 'LineString', coordinates: [[0, 1, 2], [3, 4, 5]] },
        { type: 'Point', coordinates: [] },
      ],
    },
  ];
  for (const geometry of geometries) {
    assert.deepEqual(wkbToGeoJSON(geoJSONToWkb(geometry)), geometry);
  }
});

test('rejects invalid GeoJSON and unsupported WKB dimensions', () => {
  assert.throws(
    () => geoJSONToWkb({ type: 'LineString', coordinates: [[1, 2]] }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(
    () => geoJSONToWkb({
      type: 'Polygon',
      coordinates: [[[0, 0], [1, 0], [1, 1], [0, 1]]],
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  const measuredPoint = geoJSONToWkb({
    type: 'Point', coordinates: [1, 2],
  });
  new DataView(
    measuredPoint.buffer,
    measuredPoint.byteOffset,
    measuredPoint.byteLength,
  ).setUint32(1, 2001, true);
  assert.throws(
    () => wkbToGeoJSON(measuredPoint),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});

test('validates geometry containers, positions, and coordinate dimensions', () => {
  const invalid = [
    null,
    { type: 'Circle', coordinates: [] },
    { type: 'LineString', coordinates: null },
    { type: 'Point', coordinates: [1] },
    { type: 'Point', coordinates: [1, 'north'] },
    { type: 'Point', coordinates: [1, Number.POSITIVE_INFINITY] },
    {
      type: 'LineString',
      coordinates: [[0, 0], [1, 2, 3]],
    },
    {
      type: 'GeometryCollection',
      geometries: [
        { type: 'Point', coordinates: [0, 0] },
        { type: 'Point', coordinates: [0, 0, 1] },
      ],
    },
  ];
  for (const geometry of invalid) {
    assert.throws(
      () => geoJSONToWkb(geometry),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  }

  const emptyMember = { type: 'MultiPoint', coordinates: [[], [1, 2]] };
  assert.deepEqual(
    wkbToGeoJSON(geoJSONToWkb(emptyMember)),
    emptyMember,
  );
});

test('reads big endian WKB and rejects non-finite coordinates', () => {
  const bytes = new Uint8Array(21);
  const view = new DataView(bytes.buffer);
  view.setUint8(0, 0);
  view.setUint32(1, 1, false);
  view.setFloat64(5, -73.98, false);
  view.setFloat64(13, 40.75, false);
  assert.deepEqual(wkbToGeoJSON(bytes), {
    type: 'Point',
    coordinates: [-73.98, 40.75],
  });

  view.setFloat64(5, Number.POSITIVE_INFINITY, false);
  assert.throws(
    () => wkbToGeoJSON(bytes),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});
