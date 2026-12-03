import { IcebergError } from '../errors.js';
import { INT_MAX, INT_MIN } from '../metadata/schema/values.js';
import { littleEndian } from './format.js';
import { packOneBit } from './hybrid-encoding.js';
import type { DecodedArray, ParquetType } from './types.js';
import type { ByteWriter as Writer } from './write/pages/byte-writer.js';


function encodePlainInt32(
  values: DecodedArray,
  start: number,
  end: number,
  nulls: number,
  count: number,
): Uint8Array {
  let offset = 0;
  if (
    littleEndian &&
    values instanceof Int32Array &&
    !nulls &&
    start >= 0 &&
    end <= values.length
  ) {
    return new Uint8Array(
      values.buffer,
      values.byteOffset + start * 4,
      count * 4,
    );
  }
  const bytes = new Uint8Array(count * 4);
  const view = new DataView(bytes.buffer);
  for (let index = start; index < end; index++) {
    const value = values[index];
    if (nulls && value == null) {
      continue;
    }
    if (
      typeof value !== 'number' ||
      !Number.isInteger(value) ||
      value < INT_MIN ||
      value > INT_MAX
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Expected a Parquet INT32 value, got ${value}`,
      );
    }
    view.setInt32(offset, value, true);
    offset += 4;
  }
  return bytes;
}

function plainFloatBytes(
  values: DecodedArray, start: number, end: number, nulls: number,
  type: ParquetType,
): Uint8Array | undefined {
  if (littleEndian && !nulls && start >= 0 && end <= values.length && (
    (type === 'FLOAT' && values instanceof Float32Array) ||
    (type === 'DOUBLE' && values instanceof Float64Array)
  )) {
    return new Uint8Array(values.buffer,
      values.byteOffset + start * values.BYTES_PER_ELEMENT,
      (end - start) * values.BYTES_PER_ELEMENT);
  }
}

export function encodePlainFixed(
  values: DecodedArray,
  start: number,
  end: number,
  nulls: number,
  type: ParquetType,
): Uint8Array | undefined {
  const count = end - start - nulls;
  let offset = 0;
  const direct = plainFloatBytes(values, start, end, nulls, type);
  if (direct) {
    return direct;
  }
  switch (type) {
    case 'INT32':
      return encodePlainInt32(values, start, end, nulls, count);
    case 'BOOLEAN':
      if (values instanceof Uint8Array) {
        const bytes = new Uint8Array(Math.ceil(count / 8));
        packOneBit(bytes, values, start, end);
        return bytes;
      }
      return;
    case 'INT64': {
      const bytes = new Uint8Array(count * 8);
      const view = new DataView(bytes.buffer);
      for (let index = start; index < end; index++) {
        const value = values[index];
        if (nulls && value == null) {
          continue;
        }
        if (typeof value !== 'bigint') {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Expected a Parquet INT64 value, got ${value}`,
          );
        }
        view.setBigInt64(offset, value, true);
        offset += 8;
      }
      return bytes;
    }
    case 'FLOAT': {
      const bytes = new Uint8Array(count * 4);
      const view = new DataView(bytes.buffer);
      for (let index = start; index < end; index++) {
        const value = values[index];
        if (nulls && value == null) {
          continue;
        }
        if (typeof value !== 'number') {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Expected a Parquet FLOAT value, got ${value}`,
          );
        }
        view.setFloat32(offset, value, true);
        offset += 4;
      }
      return bytes;
    }
    case 'DOUBLE': {
      const bytes = new Uint8Array(count * 8);
      const view = new DataView(bytes.buffer);
      for (let index = start; index < end; index++) {
        const value = values[index];
        if (nulls && value == null) {
          continue;
        }
        if (typeof value !== 'number') {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Expected a Parquet DOUBLE value, got ${value}`,
          );
        }
        view.setFloat64(offset, value, true);
        offset += 8;
      }
      return bytes;
    }
  }
}

export function writePlain(
  writer: Writer,
  values: DecodedArray,
  type: ParquetType,
  width: number | undefined,
): void {
  const fixed = encodePlainFixed(values, 0, values.length, 0, type);
  if (fixed) {
    writer.appendBytes(fixed);
    return;
  }
  if (type === 'BOOLEAN') {
    const bytes = new Uint8Array(Math.ceil(values.length / 8));
    const view = new DataView(bytes.buffer);
    for (let index = 0; index < values.length; index++) {
      const value = values[index];
      if (typeof value !== 'boolean') {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Expected a Parquet BOOLEAN value, got ${value}`,
        );
      }
      if (value) {
        const byte = index >>> 3;
        view.setUint8(byte, view.getUint8(byte) | (1 << (index & 7)));
      }
    }
    writer.appendBytes(bytes);
    return;
  }
  if (type !== 'BYTE_ARRAY' && type !== 'FIXED_LEN_BYTE_ARRAY') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported Parquet PLAIN type ${type}`,
    );
  }
  if (type === 'FIXED_LEN_BYTE_ARRAY' && !width) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Expected a width for Parquet FIXED_LEN_BYTE_ARRAY',
    );
  }
  for (const value of values) {
    const bytes =
      type === 'BYTE_ARRAY' && typeof value === 'string'
        ? Buffer.from(value)
        : value;
    if (!(bytes instanceof Uint8Array)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Expected Parquet ${type} bytes`,
      );
    }
    if (type === 'BYTE_ARRAY') {
      writer.appendUint32(bytes.length);
    } else if (bytes.length !== width) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Expected ${width} Parquet FIXED_LEN_BYTE_ARRAY bytes`,
      );
    }
    writer.appendBytes(bytes);
  }
}
