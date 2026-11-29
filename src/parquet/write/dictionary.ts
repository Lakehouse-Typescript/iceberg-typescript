import { IcebergError } from '../../errors.js';
import { nullPrototypeRecord } from '../../metadata/values.js';
import type { DecodedArray, ParquetType } from '../types.js';
import { buildFloatDictionary } from './float-dictionary.js';
import { dictionaryWorthwhile } from './dictionary-size.js';
import { ByteWriter } from './byte-writer.js';
import {
  writeRleBitPackedHybrid,
  writeRleBitPackedHybridRange,
} from '../hybrid-encoding.js';
import { binary } from '../../values/index.js';
import { utf8Length } from '../../values/utf8-length.js';
import { compareParquetBytes } from './values.js';
import {
  buildRequiredInt32Dictionary,
  maxTypedDictionaryRows,
  sampleInt32Dictionary,
} from './int32-dictionary.js';

export function estimateValueSize(
  value: unknown,
  type: ParquetType,
  width?: number,
): number {
  if (value == null) {
    return 0;
  }
  switch (type) {
    case 'BOOLEAN':
      return 1 / 8;
    case 'INT32':
    case 'FLOAT':
      return 4;
    case 'INT64':
    case 'DOUBLE':
      return 8;
    case 'INT96':
      return 12;
    case 'FIXED_LEN_BYTE_ARRAY':
      return width ?? 0;
    case 'BYTE_ARRAY':
      if (typeof value === 'string') {
        return value.length;
      }
      if (value instanceof Uint8Array) {
        return value.length;
      }
      return 0;
  }
}

function binaryHash(bytes: Uint8Array): number {
  let hash = 0x811c9dc5;
  for (let index = 0; index < bytes.length; index++) {
    const byte = bytes[index];
    if (byte === undefined) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        'Missing Parquet dictionary byte',
      );
    }
    hash = Math.imul(hash ^ byte, 0x01000193);
  }
  return hash;
}

interface DictionaryEntry {
  index: number;
  size: number;
}

class Dictionary {
  readonly values: unknown[] = [];
  bytes = 0;
  private readonly indexes = new Map<unknown, DictionaryEntry>();
  private readonly buckets = new Map<
    number,
    { value: Uint8Array; entry: DictionaryEntry }[]
  >();

  constructor(
    private readonly type: ParquetType,
    private readonly width: number | undefined,
  ) {}

  add(value: unknown): DictionaryEntry {
    const known = this.indexes.get(value);
    if (known !== undefined) {
      return known;
    }

    let bucket: { value: Uint8Array; entry: DictionaryEntry }[] | undefined;
    if (value instanceof Uint8Array) {
      const hash = binaryHash(value);
      bucket = this.buckets.get(hash);
      if (!bucket) {
        this.buckets.set(hash, (bucket = []));
      }
      for (const candidate of bucket) {
        if (compareParquetBytes(value, candidate.value) === 0) {
          this.indexes.set(value, candidate.entry);
          return candidate.entry;
        }
      }
    }

    const index = this.values.length;
    const size =
      this.type === 'BYTE_ARRAY'
        ? 4 +
          (typeof value === 'string'
            ? utf8Length(value)
            : binary(value).length)
        : estimateValueSize(value, this.type, this.width);
    const entry = { index, size };
    if (bucket && value instanceof Uint8Array) {
      bucket.push({ value, entry });
    }
    this.values.push(value);
    this.bytes += size;
    this.indexes.set(value, entry);
    return entry;
  }
}

export function writeDictionaryIndices(
  writer: ByteWriter,
  values: DecodedArray,
): void {
  let largest = 0;
  for (const index of values) {
    if (typeof index !== 'number' || !Number.isInteger(index) || index < 0) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid Parquet dictionary index',
      );
    }
    largest = Math.max(largest, index);
  }
  const width = Math.ceil(Math.log2(largest + 1));
  writer.appendUint8(width);
  writeRleBitPackedHybrid(writer, values, width);
}

// These indexes have already been validated by the dictionary builder.
export function encodeDictionaryPage(
  values: number[] | Int32Array,
  start: number,
  end: number,
  nullCount: number,
  maxIndex?: number,
): Uint8Array {
  let largest = 0;
  let dense: number[] | undefined;
  if (nullCount) {
    dense = new Array<number>(end - start - nullCount);
    let index = 0;
    for (let row = start; row < end; row++) {
      const value = values[row];
      if (value === undefined || value === -1) {
        continue;
      }
      if (value < 0) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Invalid Parquet dictionary index',
        );
      }
      dense[index++] = value;
      if (value > largest) {
        largest = value;
      }
    }
    if (index !== end - start - nullCount) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid Parquet dictionary null count',
      );
    }
  } else {
    for (let row = start; row < end; row++) {
      const value = values[row];
      if (value === undefined || value < 0) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Invalid Parquet dictionary index',
        );
      }
      if (value > largest) {
        largest = value;
      }
      if (largest === maxIndex) {
        break;
      }
    }
  }
  const width = 32 - Math.clz32(largest);
  const writer = new ByteWriter();
  writer.appendUint8(width);
  writeRleBitPackedHybridRange(
    writer,
    dense ?? values,
    width,
    dense ? 0 : start,
    dense ? dense.length : end,
  );
  return writer.getBytes();
}

export type DictionaryBuild = {
  dictionary?: DecodedArray;
  indexes?: number[] | Int32Array;
};

function indexBuffer(length: number): number[] | Int32Array {
  return length >= 4096 && length <= maxTypedDictionaryRows
    ? new Int32Array(length).fill(-1)
    : new Array<number>(length);
}

function fixedDictionaryWidth(type: ParquetType): number | undefined {
  switch (type) {
    case 'INT32':
    case 'FLOAT':
      return 4;
    case 'INT64':
    case 'DOUBLE':
      return 8;
  }
}

function sampleFixedDictionary(values: DecodedArray, count: number): boolean {
  const entries = new Set<unknown>();
  const last = values.length - 1;
  let present = 0;
  for (let i = 0; i < count; i++) {
    const value = values[Math.floor((i * last) / (count - 1))];
    if (value != null) {
      entries.add(value);
      present++;
    }
  }
  return present > 0 && entries.size <= present * 0.9;
}

function buildFixedDictionary(
  values: DecodedArray,
  width: number,
  limit: number | undefined,
  floating: boolean,
): DictionaryBuild {
  // Dictionary values alone must fit within half the largest plain page.
  const maxBytes = Math.min(limit ?? Infinity, values.length * width / 2);
  const dictionary: unknown[] = [];
  const entries = new Map<unknown, number>();
  const indexes = indexBuffer(values.length);
  let present = 0;
  let zeroSign: boolean | undefined;
  for (let slot = 0; slot < values.length; slot++) {
    const value = values[slot];
    if (value == null) {
      continue;
    }
    if (floating && value === 0) {
      const negative = Object.is(value, -0);
      // The dictionary map treats both zero signs as the same key.
      if (zeroSign !== undefined && zeroSign !== negative) {
        return {};
      }
      zeroSign = negative;
    }
    let entry = entries.get(value);
    if (entry === undefined) {
      entry = dictionary.length;
      if ((entry + 1) * width > maxBytes) {
        return {};
      }
      entries.set(value, entry);
      dictionary.push(value);
    }
    indexes[slot] = entry;
    present++;
  }
  if (!present) {
    return {};
  }
  return dictionaryWorthwhile(
    dictionary.length, present, dictionary.length * width, present * width,
  )
    ? { dictionary, indexes }
    : {};
}

function buildStringDictionary(
  values: DecodedArray,
  limit: number | undefined,
): DictionaryBuild | undefined {
  const entries = nullPrototypeRecord<DictionaryEntry | undefined>();
  const dictionary: string[] = [];
  const indexes = new Int32Array(values.length).fill(-1);
  let dictionaryBytes = 0;
  let plainBytes = 0;
  let count = 0;
  for (let slot = 0; slot < values.length; slot++) {
    const value = values[slot];
    if (value == null) {
      continue;
    }
    if (typeof value !== 'string') {
      return;
    }
    let entry = entries[value];
    if (entry === undefined) {
      const size = 4 + utf8Length(value);
      dictionaryBytes += size;
      if (limit !== undefined && dictionaryBytes > limit) {
        return {};
      }
      entry = { index: dictionary.length, size };
      dictionary.push(value);
      entries[value] = entry;
    }
    indexes[slot] = entry.index;
    plainBytes += entry.size;
    count++;
  }
  return dictionaryWorthwhile(
    dictionary.length, count, dictionaryBytes, plainBytes,
  )
    ? { dictionary, indexes }
    : {};
}

function sampledDictionary(
  values: DecodedArray,
  type: ParquetType,
  width: number | undefined,
  limit: number | undefined,
  required: boolean,
): DictionaryBuild | undefined {
  const sampleRows = 1000;
  // On a short column the sample would visit every value and duplicate the
  // dictionary build.
  if (values.length <= sampleRows) {
    return;
  }
  const ints =
    required && type === 'INT32'
      ? sampleInt32Dictionary(values, sampleRows)
      : undefined;
  if (ints) {
    if (!ints.worthwhile) {
      return {};
    }
    const packed = buildRequiredInt32Dictionary(
      values,
      ints.lower,
      ints.upper,
      limit,
    );
    if (packed) {
      return packed;
    }
  } else if (fixedDictionaryWidth(type) !== undefined) {
    return sampleFixedDictionary(values, sampleRows) ? undefined : {};
  } else {
    const sample = new Dictionary(type, width);
    let sampleBytes = 0;
    for (let i = 0; i < sampleRows; i++) {
      const value =
        values[Math.floor((i * (values.length - 1)) / (sampleRows - 1))];
      if (value != null) {
        sampleBytes += sample.add(value).size;
      }
    }
    if (!sampleBytes || sample.bytes > sampleBytes * 0.9) {
      return {};
    }
    if (
      type === 'BYTE_ARRAY' &&
      values.length >= 16_384 &&
      values.length <= maxTypedDictionaryRows &&
      sample.values.every((value) => typeof value === 'string')
    ) {
      const packed = buildStringDictionary(values, limit);
      if (packed) {
        return packed;
      }
    }
  }
}

export function buildDictionary(
  values: DecodedArray,
  type: ParquetType,
  width: number | undefined,
  limit: number | undefined,
  required = false,
): DictionaryBuild {
  if (type === 'BOOLEAN' || values.length < 2) {
    return {};
  }
  const sampled = sampledDictionary(values, type, width, limit, required);
  if (sampled) {
    return sampled;
  }
  const fixed = fixedDictionaryWidth(type);
  if (fixed !== undefined) {
    const floating = type === 'FLOAT' || type === 'DOUBLE';
    if (floating && values.length >= 4096 &&
      values.length <= maxTypedDictionaryRows) {
      const packed = buildFloatDictionary(values, fixed, limit);
      if (packed) {
        return packed;
      }
    }
    return buildFixedDictionary(values, fixed, limit, floating);
  }
  const builder = new Dictionary(type, width);
  const indexes = indexBuffer(values.length);
  let plainBytes = 0;
  let present = 0;
  for (let slot = 0; slot < values.length; slot++) {
    const value = values[slot];
    if (value == null) {
      continue;
    }
    const { index, size } = builder.add(value);
    if (limit !== undefined && builder.bytes > limit) {
      return {};
    }
    indexes[slot] = index;
    plainBytes += size;
    present++;
  }
  if (!plainBytes) {
    return {};
  }
  return dictionaryWorthwhile(
    builder.values.length, present, builder.bytes, plainBytes,
  )
    ? { dictionary: builder.values, indexes }
    : {};
}
