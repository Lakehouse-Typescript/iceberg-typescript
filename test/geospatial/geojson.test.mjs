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
