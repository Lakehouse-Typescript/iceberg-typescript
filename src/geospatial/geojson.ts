import { IcebergError } from '../errors.js';
import { InvalidWkb, visitWkb } from './wkb.js';

export type GeoJSONPosition =
  | readonly [longitude: number, latitude: number]
  | readonly [longitude: number, latitude: number, height: number];

export type GeoJSONGeometry =
  | { type: 'Point'; coordinates: GeoJSONPosition | readonly [] }
  | { type: 'LineString'; coordinates: readonly GeoJSONPosition[] }
  | { type: 'Polygon'; coordinates: readonly (readonly GeoJSONPosition[])[] }
  | {
      type: 'MultiPoint';
      coordinates: readonly (GeoJSONPosition | readonly [])[];
    }
  | {
      type: 'MultiLineString';
      coordinates: readonly (readonly GeoJSONPosition[])[];
    }
  | {
      type: 'MultiPolygon';
      coordinates: readonly (readonly (readonly GeoJSONPosition[])[])[];
    }
  | { type: 'GeometryCollection'; geometries: readonly GeoJSONGeometry[] };

function invalidGeoJSON(message: string): never {
  throw new IcebergError('INVALID_ARGUMENT', message);
}

function list(value: unknown, label: string): readonly unknown[] {
  if (!Array.isArray(value)) {
    return invalidGeoJSON(`Invalid GeoJSON ${label}`);
  }
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function readPosition(value: unknown): number[] {
  if (!Array.isArray(value) || (value.length !== 2 && value.length !== 3) ||
    !value.every((ordinate: unknown) =>
      typeof ordinate === 'number' && Number.isFinite(ordinate))) {
    return invalidGeoJSON('Invalid GeoJSON position');
  }
  return value;
}

function combineDimensions(
  left: number | undefined,
  right: number | undefined,
): number | undefined {
  if (left !== undefined && right !== undefined && left !== right) {
    return invalidGeoJSON('GeoJSON positions must use the same dimensions');
  }
  return left ?? right;
}

function sequenceDimension(
  value: unknown,
  label: string,
  minimum: number,
  ring = false,
): number | undefined {
  const positions = list(value, label);
  if (positions.length > 0 && positions.length < minimum) {
    return invalidGeoJSON(`Invalid GeoJSON ${label} length`);
  }
  let dimension: number | undefined;
  let first: number[] | undefined;
  let last: number[] | undefined;
  for (const value of positions) {
    const position = readPosition(value);
    dimension = combineDimensions(dimension, position.length);
    first ??= position;
    last = position;
  }
  if (ring && first && last && !first.every((value, index) =>
    value === last?.[index])) {
    return invalidGeoJSON('GeoJSON polygon rings must be closed');
  }
  return dimension;
}

function polygonDimension(value: unknown): number | undefined {
  let dimension: number | undefined;
  for (const ring of list(value, 'polygon coordinates')) {
    dimension = combineDimensions(
      dimension,
      sequenceDimension(ring, 'polygon ring', 4, true),
    );
  }
  return dimension;
}

function geometryDimension(geometry: unknown): number | undefined {
  if (!isRecord(geometry)) {
    return invalidGeoJSON('Invalid GeoJSON geometry');
  }
  switch (geometry.type) {
    case 'Point':
      return Array.isArray(geometry.coordinates) &&
          geometry.coordinates.length === 0
        ? undefined : readPosition(geometry.coordinates).length;
    case 'LineString':
      return sequenceDimension(geometry.coordinates, 'line string', 2);
    case 'Polygon':
      return polygonDimension(geometry.coordinates);
    case 'MultiPoint': {
      let dimension: number | undefined;
      for (const coordinates of list(geometry.coordinates, 'multi-point')) {
        if (Array.isArray(coordinates) && coordinates.length === 0) {
          continue;
        }
        dimension = combineDimensions(
          dimension, readPosition(coordinates).length,
        );
      }
      return dimension;
    }
    case 'MultiLineString': {
      let dimension: number | undefined;
      for (const line of list(geometry.coordinates, 'multi-line string')) {
        dimension = combineDimensions(
          dimension, sequenceDimension(line, 'line string', 2),
        );
      }
      return dimension;
    }
    case 'MultiPolygon': {
      let dimension: number | undefined;
      for (const polygon of list(geometry.coordinates, 'multi-polygon')) {
        dimension = combineDimensions(
          dimension, polygonDimension(polygon),
        );
      }
      return dimension;
    }
    case 'GeometryCollection': {
      let dimension: number | undefined;
      for (const member of list(geometry.geometries, 'geometry collection')) {
        dimension = combineDimensions(
          dimension, geometryDimension(member),
        );
      }
      return dimension;
    }
    default:
      return invalidGeoJSON('Unsupported GeoJSON geometry type');
  }
}

class WkbWriter {
  private readonly bytes: number[] = [];
  private readonly view = new DataView(new ArrayBuffer(8));

  byte(value: number): void {
    this.bytes.push(value);
  }

  uint32(value: number): void {
    this.bytes.push(
      value & 0xff,
      (value >>> 8) & 0xff,
      (value >>> 16) & 0xff,
      (value >>> 24) & 0xff,
    );
  }

  float64(value: number): void {
    this.view.setFloat64(0, value, true);
    const bytes = new Uint8Array(this.view.buffer);
    for (const byte of bytes) {
      this.bytes.push(byte);
    }
  }

  finish(): Uint8Array {
    return Uint8Array.from(this.bytes);
  }
}

const geometryKinds: Readonly<Record<GeoJSONGeometry['type'], number>> = {
  Point: 1,
  LineString: 2,
  Polygon: 3,
  MultiPoint: 4,
  MultiLineString: 5,
  MultiPolygon: 6,
  GeometryCollection: 7,
};

function writeHeader(
  writer: WkbWriter,
  geometry: GeoJSONGeometry,
  dimension: number,
): void {
  writer.byte(1);
  writer.uint32(geometryKinds[geometry.type] + (dimension === 3 ? 1000 : 0));
}

function writePosition(
  writer: WkbWriter,
  value: unknown,
  dimension: number,
): void {
  const position = readPosition(value);
  if (position.length !== dimension) {
    invalidGeoJSON('GeoJSON positions must use the same dimensions');
  }
  for (const ordinate of position) {
    writer.float64(ordinate);
  }
}

function writeSequence(
  writer: WkbWriter,
  value: unknown,
  dimension: number,
): void {
  const positions = list(value, 'coordinate sequence');
  writer.uint32(positions.length);
  for (const position of positions) {
    writePosition(writer, position, dimension);
  }
}

function writePolygon(
  writer: WkbWriter,
  value: unknown,
  dimension: number,
): void {
  const rings = list(value, 'polygon coordinates');
  writer.uint32(rings.length);
  for (const ring of rings) {
    writeSequence(writer, ring, dimension);
  }
}

function writeGeometry(
  writer: WkbWriter,
  geometry: GeoJSONGeometry,
  dimension: number,
): void {
  writeHeader(writer, geometry, dimension);
  switch (geometry.type) {
    case 'Point':
      if (Array.isArray(geometry.coordinates) &&
        geometry.coordinates.length === 0) {
        for (let axis = 0; axis < dimension; axis++) {
          writer.float64(Number.NaN);
        }
      } else {
        writePosition(writer, geometry.coordinates, dimension);
      }
      break;
    case 'LineString':
      writeSequence(writer, geometry.coordinates, dimension);
      break;
    case 'Polygon':
      writePolygon(writer, geometry.coordinates, dimension);
      break;
    case 'MultiPoint': {
      const positions = geometry.coordinates;
      writer.uint32(positions.length);
      for (const coordinates of positions) {
        const point: GeoJSONGeometry = {
          type: 'Point',
          coordinates,
        };
        writeGeometry(writer, point, dimension);
      }
      break;
    }
    case 'MultiLineString': {
      const lines = geometry.coordinates;
      writer.uint32(lines.length);
      for (const coordinates of lines) {
        writeGeometry(writer, {
          type: 'LineString',
          coordinates,
        }, dimension);
      }
      break;
    }
    case 'MultiPolygon': {
      const polygons = geometry.coordinates;
      writer.uint32(polygons.length);
      for (const coordinates of polygons) {
        writeGeometry(writer, {
          type: 'Polygon',
          coordinates,
        }, dimension);
      }
      break;
    }
    case 'GeometryCollection': {
      const members = geometry.geometries;
      writer.uint32(members.length);
      for (const member of members) {
        writeGeometry(writer, member, dimension);
      }
      break;
    }
  }
}

/** Encodes an XY or XYZ GeoJSON geometry as little-endian WKB. */
export function geoJSONToWkb(geometry: GeoJSONGeometry): Uint8Array {
  const dimension = geometryDimension(geometry) ?? 2;
  const writer = new WkbWriter();
  writeGeometry(writer, geometry, dimension);
  return writer.finish();
}

interface WkbHeader {
  littleEndian: boolean;
  dimension: number;
  kind: number;
}

function readWkbGeometry(
  view: DataView,
  offset: { value: number },
): GeoJSONGeometry {
  const order = view.getUint8(offset.value++);
  const littleEndian = order === 1;
  const code = view.getUint32(offset.value, littleEndian);
  offset.value += 4;
  const dimensionCode = Math.floor(code / 1000);
  const header: WkbHeader = {
    littleEndian,
    dimension: dimensionCode === 1 ? 3 : 2,
    kind: code % 1000,
  };
  if (order > 1 || dimensionCode > 1 || header.kind < 1 || header.kind > 7) {
    throw new InvalidWkb('Unsupported WKB geometry type or dimensions');
  }
  const { dimension, kind } = header;
  const float64 = (): number => {
    const value = view.getFloat64(offset.value, littleEndian);
    offset.value += 8;
    return value;
  };
  const position = (): GeoJSONPosition | readonly [] => {
    const coordinates = Array.from({ length: dimension }, float64);
    if (coordinates.every(Number.isNaN)) {
      return [];
    }
    if (!coordinates.every(Number.isFinite)) {
      throw new InvalidWkb('Invalid WKB coordinate');
    }
    if (coordinates.length === 2) {
      const [longitude, latitude] = coordinates;
      if (longitude === undefined || latitude === undefined) {
        throw new InvalidWkb('Invalid WKB coordinate');
      }
      return [longitude, latitude];
    }
    const [longitude, latitude, height] = coordinates;
    if (
      longitude === undefined || latitude === undefined || height === undefined
    ) {
      throw new InvalidWkb('Invalid WKB coordinate');
    }
    return [longitude, latitude, height];
  };
  const sequence = (): GeoJSONPosition[] => {
    const count = view.getUint32(offset.value, littleEndian);
    offset.value += 4;
    return Array.from({ length: count }, () => {
      const coordinates = position();
      if (coordinates.length === 0) {
        throw new InvalidWkb('Invalid empty WKB sequence position');
      }
      return coordinates;
    });
  };
  const polygon = (): (readonly GeoJSONPosition[])[] => {
    const count = view.getUint32(offset.value, littleEndian);
    offset.value += 4;
    return Array.from({ length: count }, () => {
      const ring = sequence();
      if (ring.length && !ring[0]?.every((value, axis) =>
        value === ring.at(-1)?.[axis])) {
        throw new InvalidWkb('Unclosed WKB ring');
      }
      return ring;
    });
  };
  if (kind === 1) {
    return { type: 'Point', coordinates: position() };
  }
  if (kind === 2) {
    return { type: 'LineString', coordinates: sequence() };
  }
  if (kind === 3) {
    return { type: 'Polygon', coordinates: polygon() };
  }
  const count = view.getUint32(offset.value, littleEndian);
  offset.value += 4;
  const children = Array.from({ length: count }, () =>
    readWkbGeometry(view, offset));
  if (kind === 4) {
    const coordinates: (GeoJSONPosition | readonly [])[] = [];
    for (const child of children) {
      if (child.type !== 'Point') {
        throw new InvalidWkb('Invalid WKB multi-point member');
      }
      coordinates.push(child.coordinates);
    }
    return { type: 'MultiPoint', coordinates };
  }
  if (kind === 5) {
    const coordinates: (readonly GeoJSONPosition[])[] = [];
    for (const child of children) {
      if (child.type !== 'LineString') {
        throw new InvalidWkb('Invalid WKB multi-line string member');
      }
      coordinates.push(child.coordinates);
    }
    return { type: 'MultiLineString', coordinates };
  }
  if (kind === 6) {
    const coordinates: (readonly (readonly GeoJSONPosition[])[])[] = [];
    for (const child of children) {
      if (child.type !== 'Polygon') {
        throw new InvalidWkb('Invalid WKB multi-polygon member');
      }
      coordinates.push(child.coordinates);
    }
    return { type: 'MultiPolygon', coordinates };
  }
  return { type: 'GeometryCollection', geometries: children };
}

/** Decodes standard XY or XYZ WKB into a GeoJSON geometry. */
export function wkbToGeoJSON(bytes: Uint8Array): GeoJSONGeometry {
  try {
    visitWkb(bytes);
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const offset = { value: 0 };
    const geometry = readWkbGeometry(view, offset);
    if (offset.value !== bytes.length) {
      throw new InvalidWkb('Trailing bytes in WKB');
    }
    return geometry;
  } catch (error) {
    if (!(error instanceof InvalidWkb)) {
      throw error;
    }
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid GeoJSON WKB', {
      cause: error,
    });
  }
}
