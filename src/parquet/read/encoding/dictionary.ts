import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import { isAscii, isUtf8 } from 'node:buffer';
import type { PackedDictionaryIndexes, PackedUtf8 }
  from '../../../rows/packed-utf8.js';
import type { LevelValues } from './levels.js';
import { readParquetHybrid } from './packed.js';
import { ParquetReadCursor } from '../file/cursor.js';
import { gatherParquetTenBitDictionary } from './small-bits.js';
import { parquetUtf8Value } from '../values/index.js';
import type { DecodedArray } from '../../types.js';
import { bytesPerMebibyte } from '../../../units/bytes.js';

type DictionaryIndexes = PackedDictionaryIndexes;

export const utf8PageBudget = 8 * bytesPerMebibyte;

function gatherDictionary<T, Output extends { [index: number]: T }>(
  dictionary: ArrayLike<T>,
  indexes: DictionaryIndexes,
  values: Output,
): Output {
  const size = dictionary.length;
  for (let index = 0; index < indexes.length; index++) {
    const entry = requiredValue(
      indexes[index],
      "gatherDictionary indexes element",
    );
    if (entry >= size) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet dictionary index',
      );
    }
    const value = dictionary[entry];
    if (value === undefined) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Missing Parquet dictionary value',
      );
    }
    values[index] = value;
  }
  return values;
}

function gatherIntDictionary(
  dictionary: Int32Array,
  indexes: DictionaryIndexes,
  values: Int32Array = new Int32Array(indexes.length),
): Int32Array {
  for (let index = 0; index < indexes.length; index++) {
    const value = dictionary[requiredValue(
      indexes[index],
      "gatherIntDictionary indexes element",
    )];
    if (value === undefined) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet dictionary index',
      );
    }
    values[index] = value;
  }
  return values;
}

export function dictionaryValues(
  dictionary: DecodedArray,
  indexes: DictionaryIndexes,
): DecodedArray {
  const { length } = indexes;
  if (dictionary instanceof Int32Array) {
    return gatherIntDictionary(dictionary, indexes);
  }
  if (dictionary instanceof BigInt64Array) {
    return gatherDictionary(dictionary, indexes, new BigInt64Array(length));
  }
  if (dictionary instanceof Float32Array) {
    return gatherDictionary(dictionary, indexes, new Float32Array(length));
  }
  if (dictionary instanceof Float64Array) {
    return gatherDictionary(dictionary, indexes, new Float64Array(length));
  }
  if (dictionary instanceof Uint8Array) {
    return gatherDictionary(dictionary, indexes, new Uint8Array(length));
  }
  if (dictionary instanceof Uint32Array) {
    return gatherDictionary(dictionary, indexes, new Uint32Array(length));
  }
  if (dictionary instanceof BigUint64Array) {
    return gatherDictionary(dictionary, indexes, new BigUint64Array(length));
  }
  return gatherDictionary(dictionary, indexes, new Array<unknown>(length));
}

export function nullableDictionaryValues(
  dictionary: readonly unknown[],
  indexes: DictionaryIndexes,
  definitions: LevelValues,
  presentLevel: number,
): unknown[] {
  const values = new Array<unknown>(definitions.length);
  const size = dictionary.length;
  let next = 0;
  for (let row = 0; row < definitions.length; row++) {
    if (definitions[row] !== presentLevel) {
      values[row] = null;
      continue;
    }
    const index = indexes[next++] ?? size;
    if (index >= size) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Invalid Parquet dictionary index',
      );
    }
    const value = dictionary[index];
    if (value === undefined) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Missing Parquet dictionary value',
      );
    }
    values[row] = value;
  }
  return values;
}

export function dictionaryIndexes(
  body: Uint8Array,
  count: number,
  entries: number | undefined,
): DictionaryIndexes {
  return decodeDictionaryIndexes(body, count, entries, false);
}

function decodeDictionaryIndexes(
  body: Uint8Array,
  count: number,
  entries: number | undefined,
  expandInt32: boolean,
): DictionaryIndexes {
  if (!count && !body.length) {
    return new Uint32Array(0);
  }
  if (count && !entries) {
    throw new IcebergError('CORRUPT_DATA', 'Missing Parquet dictionary');
  }
  const width = body[0];
  if (width === undefined) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Missing Parquet dictionary bit width',
    );
  }
  const storage = expandInt32 ? new ArrayBuffer(count * 4) : undefined;
  let indexes: DictionaryIndexes;
  // Put narrower indexes at the end of the result buffer. Reading them
  // forward leaves room to write each value without overwriting unread indexes.
  if (width > 16) {
    indexes = storage ? new Uint32Array(storage) : new Uint32Array(count);
  } else if (width > 8) {
    indexes = storage
      ? new Uint16Array(storage, count * 2, count)
      : new Uint16Array(count);
  } else {
    indexes = storage
      ? new Uint8Array(storage, count * 3, count)
      : new Uint8Array(count);
  }
  // A one-entry dictionary may omit the zero-width run.
  if (width || body.length > 1) {
    readParquetHybrid(body.subarray(1), width, indexes);
  }
  return indexes;
}

export function readIntDictionary(
  body: Uint8Array,
  count: number,
  dictionary: Int32Array,
): Int32Array {
  if (count >= 128 && dictionary.length && body[0] === 10) {
    const cursor = new ParquetReadCursor(body.subarray(1));
    const header = cursor.unsigned();
    const groups = header >>> 1;
    // A single packed run can resolve values while it unpacks the indexes.
    if (
      (header & 1) &&
      groups * 8 >= count &&
      groups * 8 <= 0x7fff_ffff &&
      cursor.remaining === groups * 10
    ) {
      const packed = cursor.take(cursor.remaining);
      return gatherParquetTenBitDictionary(packed, count, dictionary);
    }
  }
  const indexes = decodeDictionaryIndexes(body, count, dictionary.length, true);
  const values = new Int32Array(indexes.buffer);
  return gatherIntDictionary(dictionary, indexes, values);
}

// Plain BYTE_ARRAY entries have a little-endian length before each value.
export function packPlainUtf8(
  bytes: Uint8Array,
  present: number,
  count = present,
  definitions?: LevelValues,
  presentLevel = 0,
): PackedUtf8 | undefined {
  const size = bytes.byteLength - present * 4;
  if (size < 0) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet PLAIN page length');
  }
  const nullCount = count - present;
  const bitmapSize = nullCount ? Math.ceil(count / 8) : 0;
  if (size + (count + 1) * 4 + bitmapSize > utf8PageBudget) {
    return;
  }
  const nullBitmap = bitmapSize ? new Uint8Array(bitmapSize) : undefined;
  const valueOffsets = new Int32Array(count + 1);
  const data = new Uint8Array(size);
  const wire = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const ascii = isAscii(bytes);
  let input = 0;
  let output = 0;
  for (let entry = 0; entry < count; entry++) {
    if (nullBitmap && definitions?.[entry] !== presentLevel) {
      valueOffsets[entry + 1] = output;
      continue;
    }
    if (input + 4 > bytes.byteLength) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet PLAIN page length',
      );
    }
    const length = wire.getUint32(input, true);
    input += 4;
    const end = input + length;
    if (end > bytes.byteLength || output + length > size) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet PLAIN page length',
      );
    }
    const value = bytes.subarray(input, end);
    if (!ascii && !isUtf8(value)) {
      parquetUtf8Value(value);
    }
    data.set(value, output);
    output += length;
    valueOffsets[entry + 1] = output;
    if (nullBitmap) {
      const byte = entry >>> 3;
      nullBitmap[byte] = requiredValue(
        nullBitmap[byte],
        "packPlainUtf8 null-bitmap byte",
      ) | (1 << (entry & 7));
    }
    input = end;
  }
  if (input !== bytes.byteLength) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet PLAIN page length');
  }
  return {
    data,
    valueOffsets,
    length: count,
    nullCount,
    ...(nullBitmap && { nullBitmap }),
  };
}

export interface ColumnDictionary {
  values?: DecodedArray;
  packed?: PackedUtf8;
}
