import { IcebergError } from '../errors.js';
import { geospatialType } from '../geospatial/index.js';
import { validateWkbForWrite } from '../geospatial/wkb.js';
import { decimalParts, fixedSize } from '../metadata/schema/schema.js';
import { asLong, string } from '../metadata/schema/values.js';
import type { Primitive } from '../metadata/index.js';
import {
  binary, decimalValue, formatDecimal, formatUuid, int32, uuidBytes,
} from './conversion.js';
import {
  parseDate, parseTime, parseTimestamp, parseTimestampForWrite,
} from './temporal.js';
import type { TemporalLiteralType } from './temporal.js';

export function primitiveValue(type: 'boolean', value: unknown): boolean;
export function primitiveValue(type: 'string' | 'uuid', value: unknown): string;
export function primitiveValue(
  type: 'int' | 'date' | 'float' | 'double',
  value: unknown,
): number;
export function primitiveValue(
  type: Exclude<TemporalLiteralType, 'date'> | 'long',
  value: unknown,
): bigint;
export function primitiveValue(type: 'binary', value: unknown): Uint8Array;
export function primitiveValue(
  type: Primitive,
  value: unknown,
): boolean | string | number | bigint | Uint8Array;
export function primitiveValue(
  type: Primitive,
  value: unknown,
): boolean | string | number | bigint | Uint8Array {
  switch (type) {
    case 'boolean':
      if (typeof value !== 'boolean') {
        throw new IcebergError('INVALID_ARGUMENT', 'Expected a boolean');
      }
      return value;
    case 'int':
      return int32(value, 'int');
    case 'long':
      return asLong(value, 'long');
    case 'float':
    case 'double':
      if (typeof value !== 'number') {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Expected number for ${type}`,
        );
      }
      return type === 'float' ? Math.fround(value) : value;
    case 'date':
      return parseDate(value);
    case 'time':
      return parseTime(value);
    case 'timestamp':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns':
      return parseTimestamp(type, value);
    case 'string': {
      const text = string(value, 'string');
      if (!text.isWellFormed()) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'String contains an unpaired surrogate',
        );
      }
      return text;
    }
    case 'uuid':
      return formatUuid(uuidBytes(value));
    case 'binary':
      return binary(value);
    default: {
      const decimal = decimalParts(type);
      if (decimal) {
        return formatDecimal(decimalValue(type, value), decimal[1]);
      }
      const width = fixedSize(type);
      if (width !== undefined) {
        const bytes = binary(value);
        if (bytes.length !== width) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Expected ${width} bytes for ${type}`,
          );
        }
        return bytes;
      }
      if (geospatialType(type)) {
        return binary(value);
      }
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `No non-null value supported for ${type}`,
      );
    }
  }
}

export function primitiveValueForWrite(type: Primitive, value: unknown) {
  switch (type) {
    case 'timestamp':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns':
      return parseTimestampForWrite(type, value);
  }
  const spatial = type.startsWith('geo') ? geospatialType(type) : undefined;
  if (spatial) {
    const bytes = binary(value);
    validateWkbForWrite(bytes, spatial.type === 'GEOGRAPHY');
    return bytes;
  }
  return primitiveValue(type, value);
}
