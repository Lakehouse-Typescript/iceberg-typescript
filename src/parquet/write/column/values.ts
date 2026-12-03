import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import type { DecodedArray, SchemaElement } from '../../types.js';
import { decodeUtf8, signedBytes } from '../../../values/index.js';

export type ParquetBound = number | bigint | boolean | Uint8Array;

export function compareParquetBytes(
  left: Uint8Array,
  right: Uint8Array,
): number {
  if (left === right) {
    return 0;
  }
  const length = Math.min(left.length, right.length);
  for (let index = 0; index < length; index++) {
    const a = requiredValue(left[index], "compareParquetBytes left element");
    const b = requiredValue(right[index], "compareParquetBytes right element");
    if (a !== b) {
      return a - b;
    }
  }
  return left.length - right.length;
}

function decimalPhysical(
  element: SchemaElement,
  value: bigint,
): number | bigint | Uint8Array {
  if (element.type === 'INT32') {
    return Number(value);
  }
  if (element.type === 'INT64') {
    return value;
  }
  return signedBytes(value, element.type_length);
}

export function parquetPhysicalValues(
  element: SchemaElement,
  values: DecodedArray,
): DecodedArray {
  if (element.converted_type !== 'DECIMAL') {
    return values;
  }
  return Array.from<unknown, unknown>(values, (value) => {
    if (value == null) {
      return value;
    }
    if (typeof value !== 'bigint') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Expected an unscaled Parquet decimal',
      );
    }
    return decimalPhysical(element, value);
  });
}

function rawStatistic(element: SchemaElement, value: ParquetBound): Uint8Array {
  if (element.converted_type === 'DECIMAL' && typeof value === 'bigint') {
    value = decimalPhysical(element, value);
  }
  if (value instanceof Uint8Array) {
    return value;
  }
  switch (element.type) {
    case 'BOOLEAN':
      if (typeof value !== 'boolean') {
        break;
      }
      return Uint8Array.of(value ? 1 : 0);
    case 'INT32': {
      if (typeof value !== 'number') {
        break;
      }
      const bytes = Buffer.allocUnsafe(4);
      bytes.writeInt32LE(value);
      return bytes;
    }
    case 'INT64': {
      if (typeof value !== 'bigint') {
        break;
      }
      const bytes = Buffer.allocUnsafe(8);
      bytes.writeBigInt64LE(value);
      return bytes;
    }
    case 'FLOAT': {
      if (typeof value !== 'number') {
        break;
      }
      const bytes = Buffer.allocUnsafe(4);
      bytes.writeFloatLE(value);
      return bytes;
    }
    case 'DOUBLE': {
      if (typeof value !== 'number') {
        break;
      }
      const bytes = Buffer.allocUnsafe(8);
      bytes.writeDoubleLE(value);
      return bytes;
    }
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Cannot encode Parquet statistics for ${element.type}`,
  );
}

function utf8Start(bytes: Uint8Array, offset: number): number {
  while (offset > 0) {
    const byte = bytes[offset];
    if (byte === undefined || (byte & 0xc0) !== 0x80) {
      break;
    }
    offset--;
  }
  return offset;
}

function truncateUtf8(
  bytes: Uint8Array,
  limit: number,
  upper: boolean,
): Uint8Array | undefined {
  let end = utf8Start(bytes, limit);
  if (!upper) {
    return bytes.subarray(0, end);
  }
  while (end) {
    const start = utf8Start(bytes, end - 1);
    const point = decodeUtf8(bytes.subarray(start, end)).codePointAt(0);
    if (point === undefined) {
      return;
    }
    end = start;
    if (point === 0x10ffff) {
      continue;
    }
    const suffix = Buffer.from(
      String.fromCodePoint(point === 0xd7ff ? 0xe000 : point + 1),
    );
    if (end + suffix.length <= limit) {
      return Buffer.concat([bytes.subarray(0, end), suffix]);
    }
  }
}

export function parquetStatistic(
  element: SchemaElement,
  value: ParquetBound | null | undefined,
  upper: boolean,
  limit = 16,
): { bytes?: Uint8Array; truncated?: true } {
  if (value == null) {
    return {};
  }
  const bytes = rawStatistic(element, value);
  if (
    element.type !== 'BYTE_ARRAY' ||
    element.converted_type === 'DECIMAL' ||
    bytes.length <= limit
  ) {
    return { bytes };
  }
  if (element.converted_type === 'UTF8') {
    const prefix = truncateUtf8(bytes, limit, upper);
    return prefix ? { bytes: prefix, truncated: true } : { bytes };
  }
  if (!upper) {
    return { bytes: bytes.subarray(0, limit), truncated: true };
  }
  let size = limit;
  while (size > 0 && bytes[size - 1] === 0xff) {
    size--;
  }
  if (!size) {
    return { bytes };
  }
  const prefix = Uint8Array.from(bytes.subarray(0, size));
  const view = new DataView(
    prefix.buffer,
    prefix.byteOffset,
    prefix.byteLength,
  );
  view.setUint8(size - 1, view.getUint8(size - 1) + 1);
  return { bytes: prefix, truncated: true };
}
