import { utf8Length } from '../../../values/utf8-length.js';
import { IcebergError } from '../../../errors.js';
import { writeDeltaAscii } from '../../delta.js';
import type { DecodedArray } from '../../types.js';
import { ByteWriter } from '../byte-writer.js';
import { compareParquetBytes } from '../values.js';
import type { Bounds } from './bounds.js';
import type { PageSpan } from './pages.js';
import { bytesPerMebibyte } from '../../../units/bytes.js';

export interface PlainUtf8 {
  values: AsciiValues;
  lengths: Int32Array;
  ascii: boolean;
}

type AsciiValues = readonly (string | null | undefined)[];

export function utf8Values(values: DecodedArray): DecodedArray {
  if (!Array.isArray(values)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Parquet strings must be an array',
    );
  }
  return values.map((value) =>
    typeof value === 'string' ? Buffer.from(value, 'utf8') : value,
  );
}

function measureUtf8Values(
  input: readonly unknown[],
  nullable: boolean,
  prepared: Omit<PlainUtf8, 'values'>,
): input is AsciiValues {
  for (let index = 0; index < input.length; index++) {
    const value = input[index];
    if (value == null && nullable) {
      prepared.lengths[index] = -1;
      continue;
    }
    if (typeof value !== 'string') {
      return false;
    }
    const length = utf8Length(value);
    prepared.lengths[index] = length;
    prepared.ascii &&= length === value.length;
  }
  return true;
}

export function plainUtf8Lengths(
  values: DecodedArray,
  nullable: boolean,
): PlainUtf8 | undefined {
  if (!Array.isArray(values)) {
    return;
  }
  const input: unknown[] = values;
  const prepared = { lengths: new Int32Array(input.length), ascii: true };
  if (measureUtf8Values(input, nullable, prepared)) {
    return { values: input, ...prepared };
  }
}

function comparePageStrings(
  view: DataView,
  left: number,
  leftLength: number,
  right: number,
  rightLength: number,
): number {
  const length = Math.min(leftLength, rightLength);
  let index = 0;
  for (; index + 4 <= length; index += 4) {
    // Big-endian words preserve unsigned byte order.
    const a = view.getUint32(left + index);
    const b = view.getUint32(right + index);
    if (a !== b) {
      return a - b;
    }
  }
  for (; index < length; index++) {
    const a = view.getUint8(left + index);
    const b = view.getUint8(right + index);
    if (a !== b) {
      return a - b;
    }
  }
  return leftLength - rightLength;
}

function writeUtf8Page(
  { values, lengths }: PlainUtf8,
  { start, end, nullCount }: PageSpan,
  size: number,
  bounds: Bounds | undefined,
): Uint8Array {
  const bytes = Buffer.alloc(size);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = 0;
  let lower = -1;
  let lowerLength = 0;
  let upper = -1;
  let upperLength = 0;
  for (let index = start; index < end; index++) {
    const length = lengths[index];
    if (length === undefined) {
      throw new IcebergError('INTERNAL_ERROR', 'Missing Parquet string length');
    }
    if (length < 0) {
      continue;
    }
    const value = values[index];
    if (value == null) {
      throw new IcebergError('INTERNAL_ERROR', 'Missing Parquet string value');
    }
    view.setUint32(offset, length, true);
    offset += 4;
    bytes.write(value, offset, length, 'utf8');
    if (bounds) {
      if (
        lower < 0 ||
        comparePageStrings(view, offset, length, lower, lowerLength) < 0
      ) {
        lower = offset;
        lowerLength = length;
      }
      if (
        upper < 0 ||
        comparePageStrings(view, offset, length, upper, upperLength) > 0
      ) {
        upper = offset;
        upperLength = length;
      }
    }
    offset += length;
  }
  if (bounds) {
    bounds.nulls = nullCount;
    if (lower >= 0 && upper >= 0) {
      bounds.lower = bytes.slice(lower, lower + lowerLength);
      bounds.upper = upper === lower
        ? bounds.lower : bytes.slice(upper, upper + upperLength);
    }
  }
  return bytes;
}

export function plainUtf8Page(
  input: PlainUtf8,
  span: PageSpan,
  bounds: Bounds | undefined,
): Uint8Array {
  const { values, lengths, ascii } = input;
  const { start, end, byteSize, nullCount } = span;
  const count = end - start - nullCount;
  const size = byteSize + 4 * count;
  // Bound the temporary string and array for large pages.
  if (!ascii || count > 20_000 || size > 4 * bytesPerMebibyte) {
    return writeUtf8Page(input, span, size, bounds);
  }
  const parts = new Array<string>(2 * count);
  const prefixes = new Map<number, string>();
  let part = 0;
  let lower: string | undefined;
  let upper: string | undefined;
  for (let index = start; index < end; index++) {
    const length = lengths[index];
    if (length === undefined) {
      throw new IcebergError('INTERNAL_ERROR', 'Missing Parquet string length');
    }
    if (length < 0) {
      continue;
    }
    const value = values[index];
    if (value == null) {
      throw new IcebergError('INTERNAL_ERROR', 'Missing Parquet string value');
    }
    let prefix = prefixes.get(length);
    if (prefix === undefined) {
      prefix = String.fromCharCode(
        length & 255,
        (length >>> 8) & 255,
        (length >>> 16) & 255,
        length >>> 24,
      );
      prefixes.set(length, prefix);
    }
    parts[part++] = prefix;
    parts[part++] = value;
    if (bounds) {
      if (lower === undefined || value < lower) {
        lower = value;
      }
      if (upper === undefined || value > upper) {
        upper = value;
      }
    }
  }
  if (bounds) {
    bounds.nulls = nullCount;
    if (lower !== undefined && upper !== undefined) {
      bounds.lower = Buffer.from(lower);
      bounds.upper = upper === lower ? bounds.lower : Buffer.from(upper);
    }
  }
  return Buffer.from(parts.join(''), 'latin1');
}

export function plainBinaryPage(
  values: DecodedArray,
  { start, end, byteSize, nullCount }: PageSpan,
  bounds: Bounds | undefined,
): Uint8Array {
  const bytes = new Uint8Array(byteSize + 4 * (end - start - nullCount));
  const view = new DataView(bytes.buffer);
  let offset = 0;
  let lower: Uint8Array | undefined;
  let upper: Uint8Array | undefined;
  for (let row = start; row < end; row++) {
    const value = values[row];
    if (nullCount && value == null) {
      continue;
    }
    if (!(value instanceof Uint8Array)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Expected Parquet BYTE_ARRAY bytes',
      );
    }
    view.setUint32(offset, value.length, true);
    offset += 4;
    bytes.set(value, offset);
    offset += value.length;
    if (bounds) {
      if (lower === undefined || compareParquetBytes(value, lower) < 0) {
        lower = value;
      }
      if (upper === undefined || compareParquetBytes(value, upper) > 0) {
        upper = value;
      }
    }
  }
  if (offset !== bytes.length) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Invalid Parquet binary page size',
    );
  }
  if (bounds) {
    bounds.nulls = nullCount;
    if (lower !== undefined && upper !== undefined) {
      bounds.lower = lower;
      bounds.upper = upper;
    }
  }
  return bytes;
}

export function deltaAsciiPage(
  values: AsciiValues,
  start: number,
  end: number,
  count: number,
): Uint8Array {
  const writer = new ByteWriter();
  writeDeltaAscii(writer, values, start, end, count);
  return writer.getBytes();
}

export function asciiBounds(
  values: AsciiValues,
  start: number,
  end: number,
  nullCount: number,
  bounds: Bounds,
): void {
  let lower: string | undefined;
  let upper: string | undefined;
  for (let row = start; row < end; row++) {
    const value = values[row];
    if (value == null) {
      continue;
    }
    if (lower === undefined || value < lower) {
      lower = value;
    }
    if (upper === undefined || value > upper) {
      upper = value;
    }
  }
  bounds.nulls = nullCount;
  if (lower !== undefined && upper !== undefined) {
    bounds.lower = Buffer.from(lower);
    bounds.upper = upper === lower ? bounds.lower : Buffer.from(upper);
  }
}
