import { compareUtf8 } from '../values/utf8-order.js';
import { IcebergError } from '../errors.js';
import { decimalParts, fixedSize } from '../metadata/schema/schema.js';
import { string } from '../metadata/schema/values.js';
import type { Primitive } from '../metadata/index.js';
import {
  ambiguousUuidBounds,
  binary,
  dateToTimestamp,
  decimalValue,
  decodeUtf8,
  formatDecimal,
  formatUuid,
  primitiveValue,
  signedBytes,
  signedValue,
  uuidBytes,
} from '../values/index.js';

const shortInt = new Set(['int', 'date']);
const longInt = new Set([
  'long',
  'time',
  'timestamp',
  'timestamptz',
  'timestamp_ns',
  'timestamptz_ns',
]);
const floating = new Set(['float', 'double']);
const scalar = new Set([
  ...shortInt,
  ...longInt,
  ...floating,
  'boolean',
  'string',
  'binary',
  'uuid',
]);

export function hasBounds(type: Primitive): boolean {
  return (
    scalar.has(type) ||
    decimalParts(type) !== undefined ||
    fixedSize(type) !== undefined
  );
}

const surrogate = /[\uD800-\uDFFF]/;

export function compareIntegers(
  type: Primitive, a: unknown, b: unknown,
): number {
  if (
    (typeof a !== 'number' && typeof a !== 'bigint') ||
    (typeof b !== 'number' && typeof b !== 'bigint')
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Expected integer comparison values for ${type}`,
    );
  }
  const left =
    typeof a === 'number' && typeof b === 'bigint' ? BigInt(a) : a;
  const right =
    typeof b === 'number' && typeof a === 'bigint' ? BigInt(b) : b;
  if (left === right) {
    return 0;
  }
  if (left < right) {
    return -1;
  }
  return 1;
}

function compareStrings(a: unknown, b: unknown): number {
  const left = string(a, 'string');
  const right = string(b, 'string');
  if (left === right) {
    return 0;
  }
  // UTF-16 comparison preserves UTF-8 order for strings made of
  // non-surrogate BMP characters.
  if (!surrogate.test(left) && !surrogate.test(right)) {
    return left < right ? -1 : 1;
  }
  return compareUtf8(left, right);
}

// Fixed separators and lowercase hex preserve unsigned byte order.
export function compareCanonicalUuids(left: string, right: string): number {
  if (left === right) {
    return 0;
  }
  return left < right ? -1 : 1;
}

function compareFloatingPoint(
  type: Primitive,
  a: unknown,
  b: unknown,
): number {
  if (typeof a !== 'number' || typeof b !== 'number') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Expected numeric comparison values for ${type}`,
    );
  }
  if (Object.is(a, b)) {
    return 0;
  }
  if (Number.isNaN(a)) {
    return 1;
  }
  if (Number.isNaN(b)) {
    return -1;
  }
  if (a === 0 && b === 0) {
    return Object.is(a, -0) ? -1 : 1;
  }
  return a < b ? -1 : 1;
}

export function compareValues(type: Primitive, a: unknown, b: unknown): number {
  switch (type) {
    case 'boolean':
      if (typeof a !== 'boolean' || typeof b !== 'boolean') {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Expected boolean comparison values',
        );
      }
      return Number(a) - Number(b);
    case 'int':
    case 'long':
    case 'date':
    case 'time':
    case 'timestamp':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns':
      return compareIntegers(type, a, b);
    case 'binary':
      return Buffer.compare(binary(a), binary(b));
    case 'string':
      return compareStrings(a, b);
    case 'uuid':
      return compareCanonicalUuids(
        primitiveValue(type, a), primitiveValue(type, b),
      );
    case 'float':
    case 'double':
      return compareFloatingPoint(type, a, b);
    default:
      if (fixedSize(type)) {
        return Buffer.compare(binary(a), binary(b));
      }
      if (decimalParts(type)) {
        const left = decimalValue(type, a);
        const right = decimalValue(type, b);
        if (left < right) {
          return -1;
        }
        if (left > right) {
          return 1;
        }
        return 0;
      }
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Cannot compare values of type ${type}`,
  );
}

export function encodeSingleValue(type: Primitive, input: unknown): Uint8Array {
  switch (type) {
    case 'boolean':
      return Uint8Array.of(primitiveValue(type, input) ? 1 : 0);
    case 'string':
      return Buffer.from(primitiveValue(type, input));
    case 'uuid':
      return uuidBytes(input);
    case 'binary':
      return binary(input);
    case 'int':
    case 'date': {
      const result = Buffer.alloc(4);
      result.writeInt32LE(primitiveValue(type, input));
      return result;
    }
    case 'float': {
      const result = Buffer.alloc(4);
      result.writeFloatLE(primitiveValue(type, input));
      return result;
    }
    case 'double': {
      const result = Buffer.alloc(8);
      result.writeDoubleLE(primitiveValue(type, input));
      return result;
    }
    case 'long':
    case 'time':
    case 'timestamp':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns': {
      const result = Buffer.alloc(8);
      result.writeBigInt64LE(primitiveValue(type, input));
      return result;
    }
    default:
      if (fixedSize(type)) {
        return binary(primitiveValue(type, input));
      }
      if (decimalParts(type)) {
        return signedBytes(decimalValue(type, input));
      }
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Cannot encode a bound for ${type}`,
  );
}

export function decodeSingleValue(
  type: 'string' | 'uuid',
  input: Uint8Array,
): string;
export function decodeSingleValue(
  type: 'int' | 'long',
  input: Uint8Array,
): number | bigint;
export function decodeSingleValue(
  type: Primitive,
  input: Uint8Array,
): boolean | number | bigint | string | Uint8Array;
export function decodeSingleValue(
  type: Primitive,
  input: Uint8Array,
): boolean | number | bigint | string | Uint8Array {
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  const width = bytes.length;
  const decimal = decimalParts(type);
  if (decimal) {
    return formatDecimal(signedValue(bytes), decimal[1]);
  }
  const fixed = fixedSize(type);
  if (type === 'binary' || (fixed !== undefined && width === fixed)) {
    return input;
  }
  if (type === 'string') {
    return decodeUtf8(input);
  }
  if (type === 'uuid') {
    return formatUuid(input);
  }
  if (type === 'boolean' && width === 1) {
    return bytes[0] !== 0;
  }
  if (width === 4) {
    if (shortInt.has(type)) {
      return bytes.readInt32LE();
    }
    if (type === 'long') {
      return BigInt(bytes.readInt32LE());
    }
    if (floating.has(type)) {
      return bytes.readFloatLE();
    }
    if (type === 'timestamp' || type === 'timestamp_ns') {
      return dateToTimestamp(bytes.readInt32LE(), type);
    }
  }
  if (width === 8) {
    if (type === 'double') {
      return bytes.readDoubleLE();
    }
    if (longInt.has(type)) {
      return bytes.readBigInt64LE();
    }
  }
  throw new IcebergError(
    'CORRUPT_DATA',
    `Invalid bound length ${width} for ${type}`,
  );
}

export function isFloatingBound(type: Primitive): boolean {
  return floating.has(type);
}

export function decodeMetricBound(
  type: Primitive,
  input: Uint8Array | null | undefined,
): ReturnType<typeof decodeSingleValue> | undefined {
  if (input == null) {
    return;
  }
  const bound = decodeSingleValue(type, input);
  return Number.isNaN(bound) ? undefined : bound;
}

export function decodeMetricBounds(
  type: Primitive,
  lower: Uint8Array | null | undefined,
  upper: Uint8Array | null | undefined,
): readonly [
  ReturnType<typeof decodeMetricBound>, ReturnType<typeof decodeMetricBound>,
] {
  if (type === 'uuid' && ambiguousUuidBounds(lower, upper)) {
    return [undefined, undefined];
  }
  const min = decodeMetricBound(type, lower);
  const max = decodeMetricBound(type, upper);
  if (min !== undefined && max !== undefined &&
      compareValues(type, min, max) > 0) {
    return [undefined, undefined];
  }
  return [min, max];
}
