import type { BoundingBox, GeospatialStatistics } from '../parquet/types.js';
import { requiredValue } from '../required-value.js';
import type { GeographyAlgorithm } from './index.js';
import {
  ellipsoidalLatitudes,
  ellipsoidalMeridianLatitude,
  ellipsoidalPolygon,
  longitudeDelta,
} from './ellipsoid.js';
import {
  checkGeographyCoordinate, InvalidWkb, visitWkb, type Point,
} from './wkb.js';

type Ordinates = [number, number, number, number];

type Interval = [west: number, east: number];
const longitudeLimit = 180;

class LongitudeBounds {
  private readonly intervals: Interval[] = [];

  clear(): void {
    this.intervals.length = 0;
  }

  add(west: number, east: number): void {
    if (west > east) {
      this.addSegment(west, longitudeLimit);
      this.addSegment(-longitudeLimit, east);
    } else {
      this.addSegment(west, east);
    }
  }

  private addSegment(west: number, east: number): void {
    let start = 0;
    while ((this.intervals[start]?.[1] ?? Infinity) < west) {
      start++;
    }
    let end = start;
    for (let next = this.intervals[end]; next && next[0] <= east;
      next = this.intervals[++end]) {
      west = Math.min(west, next[0]);
      east = Math.max(east, next[1]);
    }
    this.intervals.splice(start, end - start, [west, east]);
    if (this.intervals.length > 64) {
      // Fill the smallest gap to keep memory bounded without losing coverage.
      let index = 0;
      let size = Infinity;
      this.intervals.forEach(([low], i) => {
        const previous = this.intervals[i - 1];
        if (previous && low - previous[1] < size) {
          index = i - 1;
          size = low - previous[1];
        }
      });
      const a = this.intervals[index];
      const b = this.intervals[index + 1];
      if (a && b) {
        this.intervals.splice(index, 2, [a[0], b[1]]);
      }
    }
  }

  bounds(): Interval | undefined {
    const first = this.intervals[0];
    const last = this.intervals.at(-1);
    if (!first || !last) {
      return;
    }
    let result: Interval = [first[0], last[1]];
    let largestGap = 360 + first[0] - last[1];
    this.intervals.forEach(([west], i) => {
      const previous = this.intervals[i - 1];
      if (previous && west - previous[1] > largestGap) {
        largestGap = west - previous[1];
        result = [west, previous[1]];
      }
    });
    return result;
  }
}

type Vector = readonly [x: number, y: number, z: number];
const radians = Math.PI / 180;
const latitudePadding = 1e-10;
const northPole = 1;
const southPole = 2;

function unit([long, lat]: Point): Vector {
  const x = long * radians;
  const y = lat * radians;
  const latitudeCosine = Math.cos(y);
  return [
    latitudeCosine * Math.cos(x),
    latitudeCosine * Math.sin(x),
    Math.sin(y),
  ];
}

/** Bounds a geodesic edge. Undefined indicates an ambiguous edge. */
function geographyEdge(a: Point, b: Point, algorithm: GeographyAlgorithm) {
  const distance = longitudeDelta(a[0], b[0]);
  const p = unit(a);
  const q = unit(b);
  const dot = p[0] * q[0] + p[1] * q[1] + p[2] * q[2];
  const cross = Math.hypot(
    p[1] * q[2] - p[2] * q[1],
    p[2] * q[0] - p[0] * q[2],
    p[0] * q[1] - p[1] * q[0],
  );
  if (dot < 0 && cross < 1e-12) {
    return;
  }
  let south = Math.min(a[1], b[1]);
  let north = Math.max(a[1], b[1]);
  const aIsPole = Math.abs(a[1]) === 90;
  const bIsPole = Math.abs(b[1]) === 90;
  if (aIsPole || bIsPole) {
    const meridian = aIsPole ? b[0] : a[0];
    return { west: meridian, east: meridian, south, north };
  }
  if (distance === -180) {
    // The minor arc between opposite meridians passes through one pole.
    const x = a[0] === 180 ? -180 : a[0];
    const y = b[0] === 180 ? -180 : b[0];
    return {
      west: Math.min(x, y), east: Math.max(x, y),
      south: a[1] + b[1] < 0 ? -90 : south,
      north: a[1] + b[1] > 0 ? 90 : north,
    };
  }
  if (algorithm !== 'SPHERICAL') {
    ({ south, north } = ellipsoidalLatitudes(a, b, distance, algorithm));
  } else if (cross > 1e-12) {
    const angle = Math.atan2(cross, dot);
    const tangentZ = (q[2] - dot * p[2]) / cross;
    const phase = Math.atan2(tangentZ, p[2]);
    const amplitude = Math.asin(Math.min(1, Math.hypot(p[2], tangentZ))) /
      radians;
    if (phase >= 0 && phase <= angle) {
      north = Math.max(north, amplitude);
    }
    const trough = phase <= 0 ? phase + Math.PI : phase - Math.PI;
    if (trough >= 0 && trough <= angle) {
      south = Math.min(south, -amplitude);
    }
  }
  const latitude = {
    south: Math.max(-90, south - latitudePadding),
    north: Math.min(90, north + latitudePadding),
  };
  if (distance === 0 && Math.abs(a[0] - b[0]) === 360) {
    return { west: -180, east: -180, ...latitude };
  }
  return {
    west: distance >= 0 ? a[0] : b[0],
    east: distance >= 0 ? b[0] : a[0],
    ...latitude,
  };
}

/** Returns the poles contained by the smaller interior of a ring. */
function geographyRingPoles(
  view: DataView, start: number, stride: number, count: number,
  littleEndian: boolean, ellipsoidal: boolean,
): number | undefined {
  const pointAt = (index: number): Point => [
    view.getFloat64(start + index * stride, littleEndian),
    view.getFloat64(start + index * stride + 8, littleEndian),
  ];
  const [longitude, latitude] = pointAt(0);
  const anchor = latitude >= 0 ? 1 : -1;
  let gap = 360;
  for (let index = 1; index < count - 1; index++) {
    const distance = (pointAt(index)[0] - longitude + 360) % 360;
    if (distance > 0) {
      gap = Math.min(gap, distance);
    }
  }
  // A meridian strictly between vertex longitudes intersects edges away from
  // vertices. The closest crossing to each pole identifies its inside side.
  const meridian = longitude + gap / 2;
  const x = Math.cos(meridian * radians);
  const y = Math.sin(meridian * radians);
  let area = 0;
  let north = -Infinity;
  let south = Infinity;
  let northSide = 0;
  let southSide = 0;
  let from = pointAt(0);
  let p = unit(from);
  const polygon = ellipsoidal ? ellipsoidalPolygon() : undefined;
  polygon?.add(from);
  for (let index = 1; index < count; index++) {
    const to = pointAt(index);
    const q = unit(to);
    const nx = p[1] * q[2] - p[2] * q[1];
    const ny = p[2] * q[0] - p[0] * q[2];
    const nz = p[0] * q[1] - p[1] * q[0];
    const dot = p[0] * q[0] + p[1] * q[1] + p[2] * q[2];
    const edge = longitudeDelta(from[0], to[0]);
    const crossing = longitudeDelta(from[0], meridian);
    if (polygon) {
      if (index < count - 1) {
        polygon.add(to);
      }
    } else {
      area += 2 * Math.atan2(anchor * nz, 1 + anchor * (p[2] + q[2]) + dot);
    }
    if (
      (ellipsoidal || nz !== 0) && crossing * edge > 0 &&
      Math.abs(crossing) < Math.abs(edge)
    ) {
      const sign = Math.sign(ellipsoidal ? edge : nz);
      const intersection = ellipsoidal
        ? ellipsoidalMeridianLatitude(from, to, crossing) * radians
        : Math.atan2(-sign * (nx * x + ny * y), Math.abs(nz));
      if (!Number.isFinite(intersection)) {
        return;
      }
      if (intersection > north) {
        north = intersection;
        northSide = sign;
      }
      if (intersection < south) {
        south = intersection;
        southSide = -sign;
      }
    }
    from = to;
    p = q;
  }
  if (northSide === 0) {
    return 0;
  }
  // Normalize the signed area modulo the surface area of the unit sphere.
  const interior = polygon?.area() ??
    2 * Math.atan2(Math.sin(area / 2), Math.cos(area / 2));
  if (Math.abs(Math.abs(interior) - 2 * Math.PI) < latitudePadding) {
    return;
  }
  return (interior * northSide > 0 ? northPole : 0) |
    (interior * southSide > 0 ? southPole : 0);
}

export class GeospatialMetrics {
  private readonly min: Ordinates = [NaN, NaN, NaN, NaN];
  private readonly max: Ordinates = [NaN, NaN, NaN, NaN];
  private readonly types = new Set<number>();
  private readonly longitude: LongitudeBounds | undefined;
  private readonly valueLongitude: LongitudeBounds | undefined;
  private complete = true;
  private fullGeography = false;
  private poles = 0;

  constructor(
    private readonly geography: boolean,
    private readonly algorithm: GeographyAlgorithm = 'SPHERICAL',
    private readonly wgs84Edges = false,
  ) {
    this.longitude = geography ? new LongitudeBounds() : undefined;
    this.valueLongitude = geography ? new LongitudeBounds() : undefined;
  }

  get valid(): boolean {
    return this.complete;
  }

  get usesWorldBounds(): boolean {
    return this.fullGeography;
  }

  add(bytes: Uint8Array): void {
    if (!this.complete) {
      return;
    }
    const longitude = this.valueLongitude;
    longitude?.clear();
    try {
      const { type, hasEdges } = visitWkb(bytes, (axis, value) => {
        if (Number.isNaN(value)) {
          return;
        }
        if (this.geography) {
          checkGeographyCoordinate(axis, value);
        }
        const low = requiredValue(
          this.min[axis],
          `Geospatial lower bound for axis ${axis}`,
        );
        const high = requiredValue(
          this.max[axis],
          `Geospatial upper bound for axis ${axis}`,
        );
        this.min[axis] = Number.isNaN(low) ? value : Math.min(low, value);
        this.max[axis] = Number.isNaN(high) ? value : Math.max(high, value);
        if (axis === 0) {
          longitude?.add(value, value);
        }
      }, longitude && ((from, to) => this.addEdge(longitude, from, to)),
      longitude && this.canBoundEdges() ? {
        ring: (view, start, stride, count, littleEndian) => geographyRingPoles(
          view, start, stride, count, littleEndian,
          this.algorithm !== 'SPHERICAL',
        ),
        polygon: (poles) => {
          if (poles === undefined) {
            this.fullGeography = true;
          } else {
            this.poles |= poles;
          }
        },
      } : undefined);
      const interval = longitude?.bounds();
      if (interval) {
        this.longitude?.add(...interval);
      }
      this.types.add(type);
      if (
        !this.fullGeography && this.geography && !this.canBoundEdges() &&
        hasEdges
      ) {
        this.fullGeography = true;
      }
    } catch (error) {
      if (!(error instanceof InvalidWkb)) {
        throw error;
      }
      this.complete = false;
    }
  }

  private canBoundEdges(): boolean {
    return this.algorithm === 'SPHERICAL' || this.wgs84Edges;
  }

  private addEdge(longitude: LongitudeBounds, from: Point, to: Point): void {
    if (this.fullGeography || !this.canBoundEdges()) {
      return;
    }
    const arc =
      from.every(Number.isFinite) && to.every(Number.isFinite)
        ? geographyEdge(from, to, this.algorithm)
        : undefined;
    if (!arc) {
      this.fullGeography = true;
      return;
    }
    longitude.add(arc.west, arc.east);
    this.min[1] = Math.min(this.min[1], arc.south);
    this.max[1] = Math.max(this.max[1], arc.north);
  }

  box(mode: 'file' | 'row' = 'file'): BoundingBox | undefined {
    if (!this.complete) {
      return;
    }
    const [xmin, ymin, zmin, mmin] = this.min;
    const [xmax, ymax, zmax, mmax] = this.max;
    if (Number.isNaN(xmin) || Number.isNaN(ymin)) {
      return;
    }
    if (this.fullGeography || (mode === 'file' && this.poles)) {
      return { xmin: -180, xmax: 180, ymin: -90, ymax: 90 };
    }
    const longitude = this.longitude?.bounds();
    return {
      xmin: this.poles ? -180 : longitude?.[0] ?? xmin,
      xmax: this.poles ? 180 : longitude?.[1] ?? xmax,
      ymin: (this.poles & southPole) ? -90 : ymin,
      ymax: (this.poles & northPole) ? 90 : ymax,
      ...(Number.isNaN(zmin) ? {} : { zmin, zmax }),
      ...(Number.isNaN(mmin) ? {} : { mmin, mmax }),
    };
  }

  parquetStatistics(): GeospatialStatistics | undefined {
    if (!this.complete || !this.types.size) {
      return;
    }
    const bbox = this.box();
    return {
      ...(bbox ? { bbox } : {}),
      geospatial_types: [...this.types].sort((a, b) => a - b),
    };
  }
}

export function encodeGeospatialBound(
  x: number,
  y: number,
  z?: number,
  m?: number,
): Buffer {
  const bound = Buffer.allocUnsafe(
    (() => {
      if (m !== undefined) {
        return 32;
      }
      if (z !== undefined) {
        return 24;
      }
      return 16;
    })(),
  );
  bound.writeDoubleLE(x, 0);
  bound.writeDoubleLE(y, 8);
  if (bound.length >= 24) {
    bound.writeDoubleLE(z ?? NaN, 16);
  }
  if (m !== undefined) {
    bound.writeDoubleLE(m, 24);
  }
  return bound;
}
