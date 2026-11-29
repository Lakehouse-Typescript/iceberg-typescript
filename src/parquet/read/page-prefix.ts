import { IcebergError } from '../../errors.js';
import { parquetEncodingId as encodings } from '../format.js';
import type { DecodedArray } from '../types.js';
import { dictionaryIndexes, dictionaryValues } from './dictionary.js';
import type { ColumnDictionary } from './dictionary.js';
import type { LevelValues } from './levels.js';
import { countPresentValues } from './page-body.js';
import { ParquetReadCursor } from './cursor.js';
import { readParquetDeltaInt32, unpackParquetBits32 } from './packed.js';
import type { DecodedPage, ParquetPageDecoder } from './page-data.js';

function invalidPlainLength(): never {
  throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet PLAIN page length');
}

function plainBinaryPrefix(
  bytes: Uint8Array, count: number, keep: number,
): Uint8Array[] {
  if (count > bytes.length / 4) {
    invalidPlainLength();
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const ends = new Uint32Array(keep);
  let offset = 0;
  for (let index = 0; index < count; index++) {
    if (offset + 4 > bytes.length) {
      invalidPlainLength();
    }
    offset += 4 + view.getUint32(offset, true);
    if (offset > bytes.length) {
      invalidPlainLength();
    }
    if (index < keep) {
      ends[index] = offset;
    }
  }
  if (offset !== bytes.length) {
    invalidPlainLength();
  }
  const prefix = new Uint8Array(bytes.subarray(0, ends[keep - 1] ?? 0));
  const values = new Array<Uint8Array>(keep);
  let start = 4;
  for (let index = 0; index < keep; index++) {
    const end = ends[index] ?? 0;
    values[index] = prefix.subarray(start, end);
    start = end + 4;
  }
  return values;
}

const threeBitBounds = new Map<number, Uint8Array>();

function checkThreeBitBounds(entries: number): Uint8Array {
  let table = threeBitBounds.get(entries);
  if (!table) {
    table = new Uint8Array(4096);
    for (let word = 0; word < table.length; word++) {
      table[word] = Number((word & 7) >= entries ||
        ((word >>> 3) & 7) >= entries || ((word >>> 6) & 7) >= entries ||
        (word >>> 9) >= entries);
    }
    threeBitBounds.set(entries, table);
  }
  return table;
}

function singleThreeBitIndexes(
  payload: Uint8Array, present: number, keep: number, entries: number,
): Uint8Array | undefined {
  if (payload[0] !== 3 || entries <= 0 || present < 256) {
    return;
  }
  const cursor = new ParquetReadCursor(payload.subarray(1));
  const header = cursor.unsigned();
  const groups = header >>> 1;
  if (!(header & 1) || groups !== Math.ceil(present / 8) ||
    cursor.remaining !== groups * 3) {
    return;
  }
  const bytes = cursor.take(groups * 3);
  if (entries < 8) {
    const table = checkThreeBitBounds(entries);
    const full = Math.floor(present / 8) * 3;
    for (let offset = 0; offset < full; offset += 3) {
      const word = (bytes[offset] ?? 0) |
        ((bytes[offset + 1] ?? 0) << 8) | ((bytes[offset + 2] ?? 0) << 16);
      if (table[word & 4095] || table[word >>> 12]) {
        throw new IcebergError(
          'CORRUPT_DATA', 'Invalid Parquet dictionary index',
        );
      }
    }
    const word = (bytes[full] ?? 0) |
      ((bytes[full + 1] ?? 0) << 8) | ((bytes[full + 2] ?? 0) << 16);
    for (let bit = 0; bit < (present % 8) * 3; bit += 3) {
      if (((word >>> bit) & 7) >= entries) {
        throw new IcebergError(
          'CORRUPT_DATA', 'Invalid Parquet dictionary index',
        );
      }
    }
  }
  const indexes = new Uint8Array(keep);
  unpackParquetBits32(bytes, 3, indexes, 0, keep);
  return indexes;
}

function dictionaryPrefix(
  payload: Uint8Array, present: number, keep: number, entries: DecodedArray,
): DecodedArray {
  const direct = singleThreeBitIndexes(payload, present, keep, entries.length);
  if (direct) {
    return dictionaryValues(entries, direct);
  }
  const indexes = dictionaryIndexes(payload, present, entries.length);
  for (let index = keep; index < indexes.length; index++) {
    const entry = indexes[index] ?? entries.length;
    if (entry >= entries.length) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Invalid Parquet dictionary index',
      );
    }
    if (entries[entry] === undefined) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Missing Parquet dictionary value',
      );
    }
  }
  return dictionaryValues(entries, indexes.subarray(0, keep));
}

export function decodeFlatPagePrefix(
  payload: Uint8Array,
  present: number,
  encoding: number,
  dictionary: ColumnDictionary | undefined,
  { column, convert, levels }: ParquetPageDecoder,
  definitions: LevelValues | undefined,
  count: number,
  sourceCount: number,
): DecodedPage | undefined {
  let values: DecodedArray;
  if (
    encoding === encodings.PLAIN && column.type === 'BYTE_ARRAY' && !convert
  ) {
    values = plainBinaryPrefix(
      payload, present,
      countPresentValues(definitions, count, levels.definition),
    );
  } else if (encoding === encodings.DELTA_BINARY_PACKED &&
    column.type === 'INT32' && !convert && present > 0) {
    const cursor = new ParquetReadCursor(payload);
    const keep = countPresentValues(definitions, count, levels.definition);
    values = readParquetDeltaInt32(cursor, present, keep);
    if (cursor.remaining) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Unexpected trailing Parquet page values',
      );
    }
  } else if (
    (encoding === encodings.RLE_DICTIONARY ||
      encoding === encodings.PLAIN_DICTIONARY) &&
    dictionary?.values && !dictionary.packed
  ) {
    values = dictionaryPrefix(
      payload, present,
      countPresentValues(definitions, count, levels.definition),
      dictionary.values,
    );
  } else {
    return;
  }
  return {
    definitions, repetitions: undefined, values, count, rows: count,
    sourceCount, convert: undefined,
  };
}
