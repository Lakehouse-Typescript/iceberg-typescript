// Azimuth formulas adapted from Boost.Geometry. See THIRD_PARTY_NOTICES.
import {
  authalicRadiusSquared, flattening, inverseArc, inverseAzimuths,
  signedPolygonArea,
} from './geodesic/wgs84.js';
import type { GeographyAlgorithm } from './index.js';
import type { Point } from './wkb.js';

type EllipsoidalAlgorithm = Exclude<GeographyAlgorithm, 'SPHERICAL'>;
type Azimuths = [start: number, end: number];

const radians = Math.PI / 180;

export function longitudeDelta(from: number, to: number): number {
  return ((to - from + 540) % 360) - 180;
}

export function isWgs84(crs: string): boolean {
  return ['OGC:CRS84', 'OGC:CRS84H', 'EPSG:4326', 'EPSG:4979']
    .includes(crs.toUpperCase());
}

function reducedLatitude(latitude: number): number {
  return Math.atan((1 - flattening) * Math.tan(latitude));
}

function sphericalAzimuths(a: number, b: number, delta: number): Azimuths {
  const east = Math.sin(delta);
  const cosDelta = Math.cos(delta);
  const sinA = Math.sin(a);
  const sinB = Math.sin(b);
  const cosA = Math.cos(a);
  const cosB = Math.cos(b);
  return [
    Math.atan2(cosB * east, cosA * sinB - sinA * cosB * cosDelta),
    Math.atan2(cosA * east, cosA * sinB * cosDelta - sinA * cosB),
  ];
}

function karney(a: Point, b: Point): Azimuths {
  const [azi1, azi2] = inverseAzimuths(a[1], a[0], b[1], b[0]);
  return [azi1 * radians, azi2 * radians];
}

function vincenty(a: number, b: number, delta: number): Azimuths | undefined {
  const sinA = Math.sin(a);
  const sinB = Math.sin(b);
  const cosA = Math.cos(a);
  const cosB = Math.cos(b);
  let lambda = delta;
  for (let i = 0; i < 100; i++) {
    const sinLambda = Math.sin(lambda);
    const cosLambda = Math.cos(lambda);
    const sinArc = Math.hypot(
      cosB * sinLambda, cosA * sinB - sinA * cosB * cosLambda,
    );
    if (sinArc === 0) {
      return;
    }
    const cosArc = sinA * sinB + cosA * cosB * cosLambda;
    const sinEquatorialAzimuth = cosA * cosB * sinLambda / sinArc;
    const cosSquared = 1 - sinEquatorialAzimuth ** 2;
    const cosMid = cosSquared > 1e-16
      ? cosArc - 2 * sinA * sinB / cosSquared : 0;
    const correction = flattening / 16 * cosSquared *
      (4 + flattening * (4 - 3 * cosSquared));
    const next = delta + (1 - correction) * flattening * sinEquatorialAzimuth *
      (Math.atan2(sinArc, cosArc) + correction * sinArc *
        (cosMid + correction * cosArc * (2 * cosMid ** 2 - 1)));
    if (Math.abs(next - lambda) <= 1e-12) {
      return sphericalAzimuths(a, b, next);
    }
    lambda = next;
  }
}

function andoyer(a: number, b: number, delta: number): Azimuths | undefined {
  const [start, end] = sphericalAzimuths(a, b, delta);
  const haversine = Math.sin((b - a) / 2) ** 2 +
    Math.cos(a) * Math.cos(b) * Math.sin(delta / 2) ** 2;
  const arc = 2 * Math.asin(Math.sqrt(Math.min(1, haversine)));
  if (arc < 1e-7 || arc > Math.PI - 0.02) {
    return;
  }
  const ratio = arc / Math.sin(arc);
  const startCorrection =
    flattening / 2 * Math.cos(a) ** 2 * Math.sin(2 * start);
  const endCorrection = flattening / 2 * Math.cos(b) ** 2 * Math.sin(2 * end);
  return [
    start + startCorrection + endCorrection * ratio,
    end + endCorrection + startCorrection * ratio,
  ];
}

function thomas(a: number, b: number, delta: number): Azimuths | undefined {
  const average = (a + b) / 2;
  const difference = (b - a) / 2;
  const sinAverageSquared = Math.sin(average) ** 2;
  const sinDifferenceSquared = Math.sin(difference) ** 2;
  const cosAverageSquared = Math.cos(average) ** 2;
  const h = cosAverageSquared - sinDifferenceSquared;
  const l = sinDifferenceSquared + h * Math.sin(delta / 2) ** 2;
  if (l < 1e-12 || l > 0.9999) {
    return;
  }
  const arc = 2 * Math.asin(Math.sqrt(l));
  const u = 2 * sinAverageSquared * Math.cos(difference) ** 2 / (1 - l);
  const v = 2 * sinDifferenceSquared * cosAverageSquared / l;
  const ratio = arc / Math.sin(arc);
  const factor = 4 * ratio ** 2;
  const correction = 32 * ratio -
    (20 * ratio - 2 * factor * (1 - 2 * l)) * (u + v) -
    (2 * factor + 4) * (u - v);
  const scale = flattening * ratio / 2 + flattening ** 2 / 64 * correction;
  const halfDelta = (delta + 2 * h * scale * Math.sin(delta)) / 2;
  const angleA = Math.atan2(Math.cos(difference) * Math.cos(halfDelta),
    Math.sin(average) * Math.sin(halfDelta));
  const angleB = Math.atan2(-Math.sin(difference) * Math.cos(halfDelta),
    Math.cos(average) * Math.sin(halfDelta));
  return [angleA + angleB, Math.PI - angleA + angleB];
}

function azimuths(
  a: Point, b: Point, delta: number, algorithm: EllipsoidalAlgorithm,
): Azimuths {
  if (algorithm === 'KARNEY') {
    return karney(a, b);
  }
  const latitudeA = a[1] * radians;
  const latitudeB = b[1] * radians;
  if (algorithm === 'ANDOYER') {
    return andoyer(latitudeA, latitudeB, delta) ?? karney(a, b);
  }
  const reducedA = reducedLatitude(latitudeA);
  const reducedB = reducedLatitude(latitudeB);
  return (algorithm === 'THOMAS'
    ? thomas(reducedA, reducedB, delta)
    : vincenty(reducedA, reducedB, delta)) ?? karney(a, b);
}

function vertexLatitude(latitude: number, azimuth: number): number {
  // Clairaut's relation gives the latitude extremum on the auxiliary sphere.
  const reduced = reducedLatitude(latitude * radians);
  const sine = Math.abs(Math.cos(reduced) * Math.sin(azimuth));
  const vertex = Math.acos(Math.min(1, sine));
  return Math.atan(Math.tan(vertex) / (1 - flattening)) / radians;
}

export function ellipsoidalLatitudes(
  a: Point, b: Point, delta: number, algorithm: EllipsoidalAlgorithm,
): { south: number; north: number } {
  const [start, end] = azimuths(a, b, delta * radians, algorithm);
  let south = Math.min(a[1], b[1]);
  let north = Math.max(a[1], b[1]);
  const headsNorth = Math.cos(start) > 0;
  if (headsNorth !== (Math.cos(end) > 0)) {
    // Approximate azimuths can give slightly different endpoint estimates.
    const vertex = Math.max(
      vertexLatitude(a[1], start), vertexLatitude(b[1], end),
    );
    if (headsNorth) {
      north = Math.max(north, vertex);
    } else {
      south = Math.min(south, -vertex);
    }
  }
  return { south, north };
}

export function ellipsoidalMeridianLatitude(
  a: Point, b: Point, distance: number,
): number {
  const line = inverseArc(a[1], a[0], b[1], b[0]);
  let lower = 0;
  let upper = line.arc;
  let latitude = a[1];
  for (let i = 0; i < 48; i++) {
    const arc = (lower + upper) / 2;
    const point = line.position(arc);
    latitude = point.latitude;
    if ((point.longitude - a[0] < distance) === (distance > 0)) {
      lower = arc;
    } else {
      upper = arc;
    }
  }
  return latitude;
}

export function ellipsoidalPolygon() {
  const polygon = signedPolygonArea();
  return {
    add(point: Point): void {
      polygon.add(point);
    },
    area(): number {
      return polygon.area() / authalicRadiusSquared;
    },
  };
}
