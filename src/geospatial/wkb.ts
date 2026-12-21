import { IcebergError } from '../errors.js';
import { InvalidWkb } from '../error-definitions.js';


const wkbDimensionTypeStride = 1_000;

export { InvalidWkb } from '../error-definitions.js';
export type Point = [longitude: number, latitude: number];
const ordinateCount: readonly number[] = [2, 3, 3, 4];
const collectionMembers: Readonly<Record<number, readonly number[] | null>> = {
  4: [1],
  5: [2],
  6: [3],
  7: null,
  15: [3],
  16: [3, 17],
};

function geometryType(
  code: number,
  expectedKinds?: readonly number[],
  expectedDimensions?: number,
) {
  const kind = code % wkbDimensionTypeStride;
  const dimensions = Math.floor(code / wkbDimensionTypeStride);
  const width = ordinateCount[dimensions];
  const members = collectionMembers[kind];
  if (
    (kind !== 17 && members === undefined && (kind < 1 || kind > 3)) ||
    width === undefined ||
    (expectedKinds && !expectedKinds.includes(kind)) ||
    (expectedDimensions !== undefined && dimensions !== expectedDimensions)
  ) {
    throw new InvalidWkb('Unsupported WKB geometry type or dimensions');
  }
  return { kind, dimensions, width, members };
}

function validateRing(
  view: DataView, start: number, stride: number, count: number,
  little: boolean, triangle: boolean,
): void {
  if (count < 4 || (triangle && count !== 4)) {
    throw new InvalidWkb('Invalid WKB polygon ring size');
  }
  const end = start + (count - 1) * stride;
  if (
    view.getFloat64(start, little) !== view.getFloat64(end, little) ||
    view.getFloat64(start + 8, little) !== view.getFloat64(end + 8, little)
  ) {
    throw new InvalidWkb('Unclosed WKB ring');
  }
}

interface PolarBounds {
  ring(
    view: DataView, start: number, stride: number, count: number,
    little: boolean,
  ): number | undefined;
  polygon(poles: number | undefined): void;
}

export function visitWkb(
  bytes: Uint8Array,
  coordinate?: (axis: number, value: number) => void,
  edge?: (from: Point, to: Point) => void,
  polar?: PolarBounds,
) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = 0;
  let hasEdges = false;

  function requireBytes(length: number): void {
    if (length > bytes.length - offset) {
      throw new InvalidWkb('Truncated WKB');
    }
  }

  function uint32(littleEndian: boolean): number {
    requireBytes(4);
    const value = view.getUint32(offset, littleEndian);
    offset += 4;
    return value;
  }

  function point(
    littleEndian: boolean,
    dimensions: number,
    width: number,
  ): Point {
    const position: Point = [
      view.getFloat64(offset, littleEndian),
      view.getFloat64(offset + 8, littleEndian),
    ];
    for (let i = 0; i < width; i++) {
      const axis = i === 2 && dimensions === 2 ? 3 : i;
      coordinate?.(axis, view.getFloat64(offset, littleEndian));
      offset += 8;
    }
    return position;
  }

  function sequence(
    littleEndian: boolean,
    dimensions: number,
    width: number,
    ring: boolean,
    triangle = false,
  ): number | undefined {
    const count = uint32(littleEndian);
    const stride = width * 8;
    requireBytes(count * stride);
    const start = offset;
    if (ring) {
      validateRing(view, start, stride, count, littleEndian, triangle);
    } else if (count === 1) {
      throw new InvalidWkb('Invalid WKB line string size');
    }
    if (count === 0) {
      return 0;
    }
    hasEdges ||= count > 1;
    let previous = point(littleEndian, dimensions, width);
    for (let i = 1; i < count; i++) {
      const next = point(littleEndian, dimensions, width);
      edge?.(previous, next);
      previous = next;
    }
    return ring && polar
      ? polar.ring(view, start, stride, count, littleEndian) : 0;
  }

  function polygon(
    littleEndian: boolean, dimensions: number, width: number, triangle: boolean,
  ): void {
    const rings = uint32(littleEndian);
    if (triangle && rings > 1) {
      throw new InvalidWkb('A WKB triangle can only have one ring');
    }
    requireBytes(rings * 4);
    let poles = rings
      ? sequence(littleEndian, dimensions, width, true, triangle) : 0;
    for (let i = 1; i < rings; i++) {
      const hole = sequence(littleEndian, dimensions, width, true);
      poles = poles === undefined || hole === undefined
        ? undefined : poles & ~hole;
    }
    polar?.polygon(poles);
  }

  function geometry(
    depth: number,
    expectedKinds?: readonly number[],
    expectedDimensions?: number,
  ): number {
    requireBytes(5);
    const order = view.getUint8(offset++);
    if (order > 1 || depth >= 64) {
      throw new InvalidWkb('Unsupported WKB header');
    }
    const littleEndian = order === 1;
    const code = uint32(littleEndian);
    const { kind, dimensions, width, members } =
      geometryType(code, expectedKinds, expectedDimensions);
    if (kind === 1) {
      requireBytes(width * 8);
      point(littleEndian, dimensions, width);
    } else if (kind === 2) {
      sequence(littleEndian, dimensions, width, false);
    } else if (kind === 3 || kind === 17) {
      polygon(littleEndian, dimensions, width, kind === 17);
    } else {
      const children = uint32(littleEndian);
      requireBytes(children * 5);
      for (let i = 0; i < children; i++) {
        geometry(depth + 1, members ?? undefined, dimensions);
      }
    }
    return code;
  }

  const type = geometry(0);
  if (offset !== bytes.length) {
    throw new InvalidWkb('Trailing bytes in WKB');
  }
  return { type, hasEdges };
}

export function checkGeographyCoordinate(axis: number, value: number): void {
  if ((axis === 0 && Math.abs(value) > 180) ||
      (axis === 1 && Math.abs(value) > 90)) {
    throw new InvalidWkb('Coordinate outside the geography domain');
  }
}

export function validateWkbForWrite(
  bytes: Uint8Array, geography: boolean,
): void {
  try {
    visitWkb(bytes, geography ? checkGeographyCoordinate : undefined);
  } catch (error) {
    if (!(error instanceof InvalidWkb)) {
      throw error;
    }
    const type = geography ? 'geography' : 'geometry';
    throw new IcebergError('INVALID_ARGUMENT', `Invalid ${type} WKB`, {
      cause: error,
    });
  }
}
