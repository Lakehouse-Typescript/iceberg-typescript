import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  inverseArc, inverseAzimuths, signedPolygonArea,
} from '../../dist/geospatial/geodesic/wgs84.js';

function close(actual, expected, tolerance) {
  assert.ok(Math.abs(actual - expected) <= tolerance,
    `Expected ${actual} within ${tolerance} of ${expected}`);
}

// Reference values from GeographicLib for WGS84.
test('solves the inverse geodesic near antipodal points', () => {
  const [first, last] = inverseAzimuths(45, 0, -44.99999, 179.99999);
  close(first, 0.0013414614516144415, 1e-12);
  close(last, 179.99865853878174, 1e-12);
});

test('keeps longitude unrolled across the antimeridian', () => {
  const line = inverseArc(80, 179, 80, -179);
  const midpoint = line.position(line.arc / 2);
  close(midpoint.latitude, 80.00149261657594, 1e-12);
  close(midpoint.longitude, 180, 1e-12);
  close(line.position(line.arc).longitude, 181, 1e-12);
});

test('preserves signed ellipsoidal area at both geographic scales', () => {
  const cases = [
    [
      [[170, 80], [-170, 80], [-90, 86], [45, 85]],
      804367730950.0938,
    ],
    [
      [[-1e-5, 1e-5], [1e-5, 1e-5], [1e-5, -1e-5], [-1e-5, -1e-5]],
      -4.923628831719279,
    ],
  ];
  for (const [points, expected] of cases) {
    const polygon = signedPolygonArea();
    const reversed = signedPolygonArea();
    for (const point of points) {
      polygon.add(point);
    }
    for (const point of points.toReversed()) {
      reversed.add(point);
    }
    const tolerance = Math.abs(expected) * 1e-12;
    close(polygon.area(), expected, tolerance);
    close(reversed.area(), -expected, tolerance);
  }
});
