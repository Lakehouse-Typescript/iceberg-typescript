import {
  maxVariantScale,
  VariantType,
  variantDecimals,
  variantDecimalTag,
  type VariantDecimalType,
  variantDecimalDigits,
  type VariantScalar,
} from './scalar.js';
import { IcebergError } from '../errors.js';
import type { SchemaElement } from '../parquet/types.js';
import {
  binary, parseTime, signedBytes, signedValue, uuidBytes,
} from '../values/index.js';

export const variantNull = () => Buffer.of(0);

export function integerBytes(
  type: number,
  value: unknown,
  width: number,
): Buffer {
  if (
    typeof value !== 'bigint' &&
    (typeof value !== 'number' || !Number.isSafeInteger(value))
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid shredded Variant integer',
    );
  }
  return Buffer.concat([
    Buffer.of(type << 2),
    signedBytes(BigInt(value), width).reverse(),
  ]);
}

export function variableBytes(type: number, value: Uint8Array): Buffer {
  const header = Buffer.alloc(5);
  header[0] = type << 2;
  header.writeUInt32LE(value.length, 1);
  return Buffer.concat([header, value]);
}

export function stringBytes(value: string): Buffer {
  const bytes = Buffer.from(value, 'utf8');
  return bytes.length < 64
    ? Buffer.concat([Buffer.of((bytes.length << 2) | 1), bytes])
    : variableBytes(16, bytes);
}

export function floatingBytes(value: number, single: boolean): Buffer {
  const result = Buffer.alloc(single ? 5 : 9);
  result[0] = (single ? 14 : 7) << 2;
  if (single) {
    result.writeFloatLE(value, 1);
  } else {
    result.writeDoubleLE(value, 1);
  }
  return result;
}

function decimalBytes(
  unscaled: bigint,
  scale: number,
  type: VariantDecimalType,
): Buffer {
  if (!Number.isInteger(scale) || scale < 0 || scale > maxVariantScale) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid Variant decimal scale');
  }
  return Buffer.concat([
    Buffer.of(type << 2, scale),
    signedBytes(unscaled, variantDecimals[type].width).reverse(),
  ]);
}

export function encodeVariantScalar(scalar: VariantScalar): Buffer {
  switch (scalar.type) {
    case 'decimal': {
      if (typeof scalar.unscaled !== 'bigint') {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Variant decimals require an unscaled bigint',
        );
      }
      const precision = variantDecimalDigits(scalar.unscaled);
      if (precision > maxVariantScale) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          'Variant decimal precision exceeds 38 digits',
        );
      }
      return decimalBytes(
        scalar.unscaled,
        scalar.scale,
        variantDecimalTag(precision),
      );
    }
    case 'date':
      return integerBytes(11, scalar.value, 4);
    case 'time':
      return integerBytes(17, parseTime(scalar.value), 8);
    case 'timestamptz':
      return integerBytes(12, scalar.value, 8);
    case 'timestamp':
      return integerBytes(13, scalar.value, 8);
    case 'timestamptz_ns':
      return integerBytes(18, scalar.value, 8);
    case 'timestamp_ns':
      return integerBytes(19, scalar.value, 8);
    case 'uuid':
      return Buffer.concat([Buffer.of(20 << 2), uuidBytes(scalar.value)]);
    case 'float':
      if (typeof scalar.value !== 'number') {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Variant floats require a number',
        );
      }
      return floatingBytes(scalar.value, true);
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Unsupported Variant scalar type',
      );
  }
}

function encodeShreddedDecimal(
  schema: SchemaElement,
  value: unknown,
): Buffer {
  const { logical_type: logical, type: physical } = schema;
  let type: VariantDecimalType;
  if (physical === 'INT32') {
    type = VariantType.Decimal4;
  } else if (physical === 'INT64') {
    type = VariantType.Decimal8;
  } else {
    type = VariantType.Decimal16;
  }
  const scale = logical?.type === 'DECIMAL' ? logical.scale : schema.scale;
  const unscaled =
    typeof value === 'number' || typeof value === 'bigint'
      ? BigInt(value)
      : signedValue(binary(value));
  return decimalBytes(unscaled, scale ?? -1, type);
}

function encodeShreddedTime(
  logical: SchemaElement['logical_type'],
  value: unknown,
): Buffer {
  if (
    logical?.type === 'TIME' &&
    (logical.isAdjustedToUTC || logical.unit !== 'MICROS')
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid shredded Variant time annotation',
    );
  }
  return integerBytes(17, value, 8);
}

function encodeShreddedTimestamp(
  logical: SchemaElement['logical_type'],
  value: unknown,
): Buffer {
  if (logical?.type === 'TIMESTAMP' && logical.unit === 'MILLIS') {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid shredded Variant timestamp unit',
    );
  }
  const base =
    logical?.type === 'TIMESTAMP' && logical.unit === 'NANOS' ? 18 : 12;
  return integerBytes(
    base +
      (logical?.type === 'TIMESTAMP' && !logical.isAdjustedToUTC ? 1 : 0),
    value,
    8,
  );
}

function encodeShreddedInteger(
  { logical_type: logical, converted_type: converted }: SchemaElement,
  value: unknown,
): Buffer {
  if (logical?.type === 'INTEGER' && !logical.isSigned) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Shredded Variant integers must be signed',
    );
  }
  const bits =
    logical?.type === 'INTEGER'
      ? logical.bitWidth
      : Number(converted?.slice(4));
  switch (bits) {
    case 8:
      return integerBytes(3, value, 1);
    case 16:
      return integerBytes(4, value, 2);
    case 32:
      return integerBytes(5, value, 4);
    case 64:
      return integerBytes(6, value, 8);
    default:
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid shredded Variant integer width',
      );
  }
}

function encodeShreddedPhysical(
  physical: SchemaElement['type'],
  value: unknown,
): Buffer | undefined {
  switch (physical) {
    case 'BOOLEAN':
      if (typeof value !== 'boolean') {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid shredded Variant boolean',
        );
      }
      return Buffer.of((value ? 1 : 2) << 2);
    case 'INT32':
      return integerBytes(5, value, 4);
    case 'INT64':
      return integerBytes(6, value, 8);
    case 'BYTE_ARRAY':
      return variableBytes(15, binary(value));
    case 'FLOAT':
    case 'DOUBLE': {
      if (typeof value !== 'number') {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid shredded Variant floating-point value',
        );
      }
      return floatingBytes(value, physical === 'FLOAT');
    }
  }
}

function encodeShreddedAnnotated(
  schema: SchemaElement,
  value: unknown,
): Buffer | undefined {
  const { logical_type: logical, converted_type: converted } = schema;
  if (logical?.type === 'STRING' || converted === 'UTF8') {
    if (typeof value !== 'string') {
      throw new IcebergError('CORRUPT_DATA', 'Invalid shredded Variant string');
    }
    return stringBytes(value);
  }
  if (logical?.type === 'DECIMAL' || converted === 'DECIMAL') {
    return encodeShreddedDecimal(schema, value);
  }
  if (logical?.type === 'UUID') {
    return Buffer.concat([Buffer.of(20 << 2), uuidBytes(value)]);
  }
  if (logical?.type === 'DATE' || converted === 'DATE') {
    return integerBytes(11, value, 4);
  }
  if (logical?.type === 'TIME' || converted === 'TIME_MICROS') {
    return encodeShreddedTime(logical, value);
  }
  if (logical?.type === 'TIMESTAMP' || converted === 'TIMESTAMP_MICROS') {
    return encodeShreddedTimestamp(logical, value);
  }
  if (
    logical?.type === 'INTEGER' ||
    converted === 'INT_8' ||
    converted === 'INT_16' ||
    converted === 'INT_32' ||
    converted === 'INT_64'
  ) {
    return encodeShreddedInteger(schema, value);
  }
}

export function encodeShreddedVariantPrimitive(
  schema: SchemaElement,
  value: unknown,
): Buffer {
  const {
    logical_type: logical, converted_type: converted, type: physical,
  } = schema;
  const bytes = encodeShreddedAnnotated(schema, value) ??
    (!logical && !converted ? encodeShreddedPhysical(physical, value)
      : undefined);
  if (bytes) {
    return bytes;
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Unsupported shredded Variant type ${logical?.type ?? converted ?? physical
      }`,
  );
}
