import { IcebergError, withIcebergErrorCode } from '../errors.js';
import { geospatialType, projJsonProperty } from '../geospatial/index.js';
import { decimalParts, fixedSize } from '../metadata/schema/schema.js';
import { sameVectorType } from '../metadata/schema/vector.js';
import { fixedDecimalCoefficient } from './decimal-parse.js';
import { integer, isUuid, string } from '../metadata/schema/values.js';
import type { FormatVersion } from '../metadata/index.js';
import {
  denseLookupSpanPerMember,
  maxDenseIntegerLookupSpan,
  minimumDenseLookupMembers,
} from './lookup-limits.js';

export function isDatePromotion(
  before: unknown,
  after: unknown,
): after is 'timestamp' | 'timestamp_ns' {
  return (
    before === 'date' && (after === 'timestamp' || after === 'timestamp_ns')
  );
}

export function allowsPrimitivePromotion(
  before: string,
  after: string,
  version: FormatVersion,
): boolean {
  if (before === after) {
    return true;
  }
  if (before === 'unknown') {
    return after !== 'file' || version >= 4;
  }
  if (before.startsWith('vector')) {
    return sameVectorType(before, after);
  }
  if (before === 'file' || after === 'file') {
    return false;
  }
  if (before === 'int' && after === 'long') {
    return true;
  }
  if (before === 'float' && after === 'double') {
    return true;
  }
  if (version >= 3 && isDatePromotion(before, after)) {
    return true;
  }
  const width = fixedSize(before);
  if (width !== undefined) {
    return width === fixedSize(after);
  }
  const fromGeo = geospatialType(before);
  const toGeo = geospatialType(after);
  if (fromGeo && toGeo && fromGeo.type === toGeo.type) {
    const fromProperty = projJsonProperty(fromGeo.crs);
    const toProperty = projJsonProperty(toGeo.crs);
    const sameCrs =
      fromProperty !== undefined || toProperty !== undefined
        ? fromProperty === toProperty
        : fromGeo.crs.toUpperCase() === toGeo.crs.toUpperCase();
    if (!sameCrs) {
      return false;
    }
    return (
      fromGeo.type === 'GEOMETRY' ||
      (toGeo.type === 'GEOGRAPHY' && fromGeo.algorithm === toGeo.algorithm)
    );
  }
  const a = decimalParts(before);
  const b = decimalParts(after);
  return a !== undefined && b !== undefined && a[1] === b[1] && a[0] <= b[0];
}

export function floorDivide(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value < 0n && value % divisor !== 0n ? quotient - 1n : quotient;
}

export function denseIntegerLookup(
  members: ReadonlySet<number>,
): Pick<ReadonlySet<number | bigint>, 'has'> {
  if (members.size < minimumDenseLookupMembers) {
    return members;
  }
  let min = Infinity;
  let max = -Infinity;
  for (const value of members) {
    min = Math.min(min, value);
    max = Math.max(max, value);
  }
  const span = max - min + 1;
  // Bound the lookup table by both its absolute size and the number of
  // literals.
  if (
    span > Math.min(
      maxDenseIntegerLookupSpan,
      denseLookupSpanPerMember * members.size,
    )
  ) {
    return members;
  }
  const present = new Uint8Array(span);
  for (const value of members) {
    present[value - min] = 1;
  }
  return {
    has: (value) => typeof value === 'number' && present[value - min] === 1,
  };
}

export function decimalByteWidth(precision: number): number {
  return signedBytes(10n ** BigInt(precision) - 1n).length;
}

export function signedBytes(value: bigint, width?: number): Buffer {
  if (width === undefined) {
    width = 1;
    while (BigInt.asIntN(width * 8, value) !== value) {
      width++;
    }
  }
  if (BigInt.asIntN(width * 8, value) !== value) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Signed integer does not fit in the requested width',
    );
  }
  // Up to six bytes fit exactly in a JavaScript number.
  if (width >= 1 && width <= 6 && Number.isInteger(width)) {
    const bytes = Buffer.allocUnsafe(width);
    bytes.writeIntBE(Number(value), 0, width);
    return bytes;
  }
  if (width === 8) {
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeBigInt64BE(value);
    return bytes;
  }
  return Buffer.from(
    BigInt.asUintN(width * 8, value)
      .toString(16)
      .padStart(width * 2, '0'),
    'hex',
  );
}

export function signedValue(value: Uint8Array): bigint {
  if (value.length === 0) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected a signed byte array');
  }
  return BigInt.asIntN(
    value.length * 8,
    BigInt(`0x${Buffer.from(value).toString('hex')}`),
  );
}

const decimalTypeCache = new Map<string, [number, number]>();

export function decimalValue(type: string, value: unknown): bigint {
  let parts = decimalTypeCache.get(type);
  if (!parts) {
    parts = decimalParts(type);
    if (parts && type.length <= 32 && decimalTypeCache.size < 128) {
      decimalTypeCache.set(type, parts);
    }
  }
  if (!parts) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Expected a decimal type, got ${type}`,
    );
  }
  const [precision, scale] = parts;
  if (typeof value === 'string') {
    const coefficient = fixedDecimalCoefficient(value, precision, scale);
    if (coefficient !== undefined) {
      return coefficient;
    }
  }
  const text =
    typeof value === 'bigint' ? value.toString() : string(value, type);
  const match = /^([+-]?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(text);
  if (match?.[2] === undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid value ${text} for ${type}`,
    );
  }
  const fraction = match[3] ?? '';
  let digits = (match[2] + fraction).replace(/^0+/, '');
  if (!digits) {
    return 0n;
  }
  const exponent = Number(match[4] ?? 0);
  if (!Number.isSafeInteger(exponent)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid decimal exponent for ${type}`,
    );
  }
  const shift = exponent + scale - fraction.length;
  if (shift < 0) {
    const split = digits.length + shift;
    if (split < 0 || /[1-9]/.test(digits.slice(split))) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Value ${text} exceeds the scale of ${type}`,
      );
    }
    digits = digits.slice(0, split);
  }
  if (digits.length + Math.max(shift, 0) > precision) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Value ${text} exceeds the precision of ${type}`,
    );
  }
  const n = BigInt(digits.padEnd(digits.length + Math.max(shift, 0), '0'));
  return match[1] === '-' ? -n : n;
}

export function formatDecimal(value: bigint, scale: number): string {
  if (scale < 0) {
    return `${value}E+${-scale}`;
  }
  const negative = value < 0n;
  const digits = (negative ? -value : value)
    .toString()
    .padStart(scale + 1, '0');
  return (
    (negative ? '-' : '') +
    (scale === 0
      ? digits
      : digits.slice(0, -scale) + '.' + digits.slice(-scale))
  );
}

export function binary(value: unknown): Uint8Array {
  if (!(value instanceof Uint8Array)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected bytes');
  }
  return value;
}

const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
export function decodeUtf8(bytes: Uint8Array): string {
  try {
    return utf8.decode(bytes);
  } catch (error) {
    if (error instanceof TypeError) {
      throw withIcebergErrorCode(error, 'CORRUPT_DATA');
    }
    throw error;
  }
}

export function uuidText(value: unknown): string {
  const text = string(value, 'UUID');
  if (!isUuid(text)) {
    throw new IcebergError('INVALID_ARGUMENT', `Invalid UUID ${text}`);
  }
  return text;
}

export function uuidBytes(value: unknown): Buffer {
  return Buffer.from(uuidText(value).replaceAll('-', ''), 'hex');
}

// Iceberg and Java 1.12 order UUID bytes differently. Equal endpoints
// identify the same singleton under either ordering.
export function ambiguousUuidBounds(
  lower: Uint8Array | null | undefined,
  upper: Uint8Array | null | undefined,
): boolean {
  if (lower == null && upper == null) {
    return false;
  }
  return lower?.length !== 16 || upper?.length !== 16 ||
    Buffer.compare(lower, upper) !== 0;
}

export function formatUuid(value: Uint8Array): string {
  if (value.length !== 16) {
    throw new IcebergError('INVALID_ARGUMENT', 'UUID must have 16 bytes');
  }
  // Write all 32 hex digits and four separators in one pass.
  const hex = '0123456789abcdef';
  const text = Buffer.allocUnsafe(36);
  let offset = 0;
  for (let i = 0; i < 16; i++) {
    if (i === 4 || i === 6 || i === 8 || i === 10) {
      text[offset++] = 45; // '-'
    }
    const byte = value[i] ?? 0;
    text[offset++] = hex.charCodeAt(byte >>> 4);
    text[offset++] = hex.charCodeAt(byte & 15);
  }
  return text.toString('latin1');
}

export function int32(value: unknown, label: string): number {
  const result = integer(value, label);
  const signed = result | 0;
  if (signed !== result) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Expected signed 32-bit integer for ${label}`,
    );
  }
  return signed;
}

export function bloomInteger(value: unknown): bigint | undefined {
  if (typeof value === 'bigint') {
    return value;
  }
  if (
    typeof value === 'number' &&
    Number.isSafeInteger(value) &&
    !Object.is(value, -0)
  ) {
    return BigInt(value);
  }
}
