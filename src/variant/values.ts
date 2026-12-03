import {
  maxVariantScale,
  VariantType,
  variantDecimals,
  variantDecimalType,
  type VariantDecimalType,
  variantDecimalDigits,
} from './scalar.js';
import { IcebergError } from '../errors.js';
import { decimalParts, fixedSize } from '../metadata/schema/schema.js';
import type { Primitive } from '../metadata/index.js';
import {
  binary,
  dateToTimestamp,
  decodeUtf8,
  floorDivide,
  formatDecimal,
  formatUuid,
  primitiveValue,
  signedValue,
} from '../values/index.js';
import { variantDictionary, variantObjectMembers } from './containers.js';
import { variantBytes } from './value.js';
import {
  microsecondsPerDay,
  nanosecondsPerDay,
  nanosecondsPerMicrosecond,
} from '../units/time.js';

export { variantDecimalDigits } from './scalar.js';

export { VariantType, variantDecimalType } from './scalar.js';

export type VariantPrimitive = boolean | number | bigint | Uint8Array | string;

export function variantType(bytes: Uint8Array): VariantType {
  const header = bytes[0];
  if (header === undefined) {
    throw new IcebergError('CORRUPT_DATA', 'Missing Variant value header');
  }
  switch (header & 3) {
    case 1:
      return VariantType.String;
    case 2:
      return VariantType.Object;
    case 3:
      return VariantType.Array;
    default:
      return header >>> 2;
  }
}

export function variantTypeFamily(type: VariantType): VariantType {
  return type === VariantType.False ? VariantType.True : type;
}

export function variantIntegerType(type: VariantType): boolean {
  return type >= VariantType.Int8 && type <= VariantType.Int64;
}

function readVariantDecimal(
  bytes: Buffer,
  type: VariantDecimalType,
): bigint | undefined {
  const { width, max } = variantDecimals[type];
  if (bytes.length !== width + 2 || bytes.readUInt8(1) > maxVariantScale) {
    return;
  }
  const value = signedValue(Buffer.from(bytes.subarray(2)).reverse());
  return variantDecimalDigits(value) <= max ? value : undefined;
}

function readVariantNonNumeric(
  bytes: Buffer,
  type: VariantType,
  payload: number,
): VariantPrimitive | undefined {
  switch (type) {
    case VariantType.True:
    case VariantType.False:
      return payload === 0 ? bytes[0] === 4 : undefined;
    case VariantType.String: {
      const header = bytes[0];
      if (header !== undefined && (header & 3) === 1) {
        return header >>> 2 === payload
          ? decodeUtf8(bytes.subarray(1))
          : undefined;
      }
      return payload >= 4 && bytes.readUInt32LE(1) === payload - 4
        ? decodeUtf8(bytes.subarray(5))
        : undefined;
    }
    case VariantType.Binary:
      return payload >= 4 && bytes.readUInt32LE(1) === payload - 4
        ? bytes.subarray(5)
        : undefined;
    case VariantType.Uuid:
      return payload === 16 ? bytes.subarray(1) : undefined;
  }
}

export function readVariantPrimitive(
  input: Uint8Array,
  type = variantType(input),
): VariantPrimitive | undefined {
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  const payload = bytes.length - 1;
  switch (type) {
    case VariantType.Int8:
      return payload === 1 ? bytes.readInt8(1) : undefined;
    case VariantType.Int16:
      return payload === 2 ? bytes.readInt16LE(1) : undefined;
    case VariantType.Int32:
    case VariantType.Date:
      return payload === 4 ? bytes.readInt32LE(1) : undefined;
    case VariantType.Int64:
    case VariantType.Time:
    case VariantType.TimestampTz:
    case VariantType.Timestamp:
    case VariantType.TimestampTzNanos:
    case VariantType.TimestampNanos:
      return payload === 8 ? bytes.readBigInt64LE(1) : undefined;
    case VariantType.Decimal4:
    case VariantType.Decimal8:
    case VariantType.Decimal16:
      return readVariantDecimal(bytes, type);
    case VariantType.Float:
      return payload === 4 ? bytes.readFloatLE(1) : undefined;
    case VariantType.Double:
      return payload === 8 ? bytes.readDoubleLE(1) : undefined;
    default:
      return readVariantNonNumeric(bytes, type, payload);
  }
}

export function normalizedVariantPath(path: readonly string[]): string {
  const escapes: Readonly<Record<string, string>> = {
    '\b': '\\b',
    '\t': '\\t',
    '\n': '\\n',
    '\f': '\\f',
    '\r': '\\r',
    "'": "\\'",
    '\\': '\\\\',
  };
  return (
    '$' +
    path
      .map(
        (name) =>
          "['" +
          name.replace(
            // Escape control characters in variant field names.
            // oxlint-disable-next-line eslint/no-control-regex
            /[\\'\u0000-\u001f]/g,
            (character) =>
              escapes[character] ??
              '\\u' + character.charCodeAt(0).toString(16).padStart(4, '0'),
          ) +
          "']",
      )
      .join('')
  );
}

const exactTypes: Readonly<Partial<Record<Primitive, VariantType>>> = {
  boolean: VariantType.True,
  date: VariantType.Date,
  time: VariantType.Time,
  int: VariantType.Int32,
  long: VariantType.Int64,
  float: VariantType.Float,
  double: VariantType.Double,
  binary: VariantType.Binary,
  uuid: VariantType.Uuid,
  string: VariantType.String,
  timestamp: VariantType.Timestamp,
  timestamptz: VariantType.TimestampTz,
  timestamp_ns: VariantType.TimestampNanos,
  timestamptz_ns: VariantType.TimestampTzNanos,
};

export function variantCastIsTotal(
  source: VariantType,
  target: Primitive,
): boolean {
  return (
    exactTypes[target] === variantTypeFamily(source) ||
    (variantIntegerType(source) &&
      (target === 'long' ||
        (target === 'int' && source <= VariantType.Int32))) ||
    (source === VariantType.Float && target === 'double')
  );
}

function castVariantTemporal(
  type: VariantType,
  value: VariantPrimitive,
  target: Primitive,
): VariantPrimitive | null {
  const micros =
    type === VariantType.Timestamp || type === VariantType.TimestampTz;
  const nanos =
    type === VariantType.TimestampNanos ||
    type === VariantType.TimestampTzNanos;
  try {
    if (target === 'date' && typeof value === 'bigint' && (micros || nanos)) {
      const days = floorDivide(
        value,
        nanos ? nanosecondsPerDay : microsecondsPerDay,
      );
      return primitiveValue('date', Number(days));
    }
    if (
      target === 'timestamp' ||
      target === 'timestamptz' ||
      target === 'timestamp_ns' ||
      target === 'timestamptz_ns'
    ) {
      const targetNanos =
        target === 'timestamp_ns' || target === 'timestamptz_ns';
      if (type === VariantType.Date && typeof value === 'number') {
        return dateToTimestamp(
          value,
          targetNanos ? 'timestamp_ns' : 'timestamp',
        );
      }
      if (typeof value === 'bigint') {
        if (nanos && !targetNanos) {
          return floorDivide(value, nanosecondsPerMicrosecond);
        }
        if (micros && targetNanos) {
          return primitiveValue(target, value * nanosecondsPerMicrosecond);
        }
      }
    }
  } catch {
    return null;
  }
  return null;
}

export function castVariant(
  bytes: Uint8Array,
  target: Primitive,
): VariantPrimitive | null {
  const type = variantTypeFamily(variantType(bytes));
  const value = readVariantPrimitive(bytes, type);
  if (value === undefined) {
    return null;
  }
  if (exactTypes[target] === type) {
    if (type === VariantType.Uuid) {
      return formatUuid(binary(value));
    }
    if (type === VariantType.Time) {
      return primitiveValue('time', value);
    }
    return value;
  }
  if (typeof value === 'number' && variantIntegerType(type)) {
    if (target === 'int' && type < VariantType.Int32) {
      return value;
    }
    if (target === 'long') {
      return BigInt(value);
    }
  }
  if (type === VariantType.Float && target === 'double') {
    return value;
  }
  if (
    type === VariantType.Binary &&
    value instanceof Uint8Array &&
    value.length === fixedSize(target)
  ) {
    return value;
  }
  const decimal = decimalParts(target);
  if (
    decimal &&
    typeof value === 'bigint' &&
    variantDecimalType(type) &&
    bytes[1] === decimal[1] &&
    variantDecimalDigits(value) <= decimal[0]
  ) {
    return formatDecimal(value, decimal[1]);
  }
  return castVariantTemporal(type, value, target);
}

export function extractVariant(
  input: unknown,
  path: readonly string[],
  target: Primitive,
): VariantPrimitive | null {
  if (input == null) {
    return null;
  }
  const { metadata, value } = variantBytes(input);
  let raw = value;
  let dictionary: ReturnType<typeof variantDictionary> | undefined;
  for (const name of path) {
    if (variantType(raw) !== VariantType.Object) {
      return null;
    }
    dictionary ??= variantDictionary(metadata);
    const member = variantObjectMembers(raw, dictionary).get(name);
    if (!member) {
      return null;
    }
    raw = member.bytes;
  }
  return castVariant(raw, target);
}
