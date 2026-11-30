import { withIcebergErrorCode, IcebergError } from '../errors.js';
import { string } from '../metadata/values.js';
import { utf8Length } from '../values/utf8-length.js';
import { copyNullBits, countByteBits, validBitmap } from './validity-bitmap.js';
import { bytesPerMebibyte } from '../units/bytes.js';

export interface PackedUtf8 {
  length: number;
  nullCount: number;
  nullBitmap?: Uint8Array;
  valueOffsets: Int32Array;
  data: Uint8Array;
}

export function validity(values: readonly unknown[]) {
  const length = values.length;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  for (let index = 0; index < length; index++) {
    if (values[index] != null) {
      continue;
    }
    if (!nullBitmap) {
      nullBitmap = new Uint8Array(Math.ceil(length / 8)).fill(0xff);
      if (length % 8) {
        nullBitmap[nullBitmap.length - 1] = (1 << (length % 8)) - 1;
      }
    }
    const byte = index >>> 3;
    nullBitmap[byte] = (nullBitmap[byte] ?? 0) & ~(1 << (index & 7));
    nullCount++;
  }
  return { length, nullCount, ...(nullBitmap && { nullBitmap }) };
}

export function writeOffset(
  offsets: Int32Array,
  index: number,
  value: number,
): void {
  if (value > 0x7fffffff) {
    throw withIcebergErrorCode(
      new RangeError('Arrow column offsets exceed the signed 32-bit range'),
      'DATA_SIZE_LIMIT',
    );
  }
  offsets[index] = value;
}

const utf8Encoder = new TextEncoder();

export function packUtf8(values: readonly unknown[], name: string): PackedUtf8;
export function packUtf8(
  values: readonly unknown[],
  name: string,
  budget: number,
): PackedUtf8 | undefined;
export function packUtf8(
  values: readonly unknown[],
  name: string,
  budget = Infinity,
): PackedUtf8 | undefined {
  const offsetBytes = (values.length + 1) * Int32Array.BYTES_PER_ELEMENT;
  if (offsetBytes > budget) {
    return;
  }
  const shape = validity(values);
  const dataBudget = budget - offsetBytes - (shape.nullBitmap?.byteLength ?? 0);
  if (dataBudget < 0) {
    return;
  }
  const valueOffsets = new Int32Array(values.length + 1);
  const strings = new Array<string>(values.length);
  let units = 0;
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (value != null) {
      const text = string(value, name);
      strings[index] = text;
      units += text.length;
      if (units > dataBudget) {
        return;
      }
    }
    writeOffset(valueOffsets, index + 1, units);
  }
  // Bound the temporary string for batches with large values.
  const joined =
    units <= 4 * bytesPerMebibyte
      ? utf8Encoder.encode(strings.join(''))
      : undefined;
  if (joined?.length === units) {
    return { ...shape, valueOffsets, data: joined };
  }

  let size = 0;
  for (let index = 0; index < strings.length; index++) {
    const value = strings[index];
    if (value !== undefined) {
      size += utf8Length(value);
    }
    if (size > dataBudget) {
      return;
    }
    writeOffset(valueOffsets, index + 1, size);
  }
  // Pairing unmatched surrogates across values would shorten the joined bytes.
  if (joined?.length === size) {
    return { ...shape, valueOffsets, data: joined };
  }

  const data = Buffer.alloc(size);
  for (let index = 0; index < strings.length; index++) {
    const value = strings[index];
    const start = valueOffsets[index] ?? 0;
    const end = valueOffsets[index + 1] ?? 0;
    if (value && start < end) {
      data.write(value, start, end - start, 'utf8');
    }
  }
  return { ...shape, valueOffsets, data };
}

export function unpackUtf8({
  length,
  nullBitmap,
  valueOffsets,
  data,
}: PackedUtf8): (string | null)[] {
  const values = new Array<string | null>(length);
  const bytes = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  for (let row = 0; row < length; row++) {
    const present =
      !nullBitmap || ((nullBitmap[row >>> 3] ?? 0) & (1 << (row & 7))) !== 0;
    values[row] = present
      ? bytes.toString('utf8', valueOffsets[row], valueOffsets[row + 1])
      : null;
  }
  return values;
}

export type PackedDictionaryIndexes = Uint8Array | Uint16Array | Uint32Array;

interface DeferredUtf8Dictionary {
  dictionary: PackedUtf8;
  indexes: PackedDictionaryIndexes;
  size: number;
  length: number;
  offsetsReady: boolean;
  dataReady: boolean;
}

const deferredDictionaries = new WeakMap<object, DeferredUtf8Dictionary>();

function deferDictionaryPage(
  shape: Omit<PackedUtf8, 'data' | 'valueOffsets'>,
  dictionary: PackedUtf8,
  indexes: PackedDictionaryIndexes,
  size: number,
): PackedUtf8 {
  const pending = {
    dictionary, indexes, size, length: shape.length,
    offsetsReady: false, dataReady: false,
  };
  const page: PackedUtf8 = {
    ...shape,
    get valueOffsets() {
      const offsets = dictionaryOffsets(
        pending, 0, 0, shape.length, shape.nullBitmap,
      );
      Object.defineProperty(page, 'valueOffsets', {
        value: offsets, configurable: true, enumerable: true, writable: true,
      });
      pending.offsetsReady = true;
      if (pending.dataReady) {
        deferredDictionaries.delete(page);
      }
      return offsets;
    },
    get data() {
      const data = copyDictionaryBytes(
        pending.dictionary, pending.indexes, pending.size,
      );
      Object.defineProperty(page, 'data', {
        value: data, configurable: true, enumerable: true, writable: true,
      });
      pending.dataReady = true;
      if (pending.offsetsReady) {
        deferredDictionaries.delete(page);
      }
      return data;
    },
  };
  deferredDictionaries.set(page, pending);
  return page;
}

function dictionaryOffsets(
  { dictionary, indexes }: DeferredUtf8Dictionary,
  index: number,
  start: number,
  length: number,
  bitmap: Uint8Array | undefined,
): Int32Array {
  const values = new Int32Array(length + 1);
  const offsets = dictionary.valueOffsets;
  let size = 0;
  for (let row = 0; row < length; row++) {
    const position = start + row;
    if (!bitmap || ((bitmap[position >>> 3] ?? 0) & (1 << (position & 7)))) {
      const entry = indexes[index++] ?? 0;
      size += (offsets[entry + 1] ?? 0) - (offsets[entry] ?? 0);
    }
    values[row + 1] = size;
  }
  return values;
}

export function deferredUtf8Backing(
  value: object,
) {
  const pending = deferredDictionaries.get(value);
  if (pending) {
    const { dictionary, indexes, dataReady, offsetsReady, length, size } =
      pending;
    return {
      dictionary,
      indexes,
      expansionBytes: (dataReady ? 0 : size) +
        (offsetsReady ? 0 : (length + 1) * Int32Array.BYTES_PER_ELEMENT),
    };
  }
}

export function retainedUtf8Bytes(packed: PackedUtf8): number {
  const pending = deferredDictionaries.get(packed);
  const bitmap = packed.nullBitmap?.byteLength ?? 0;
  if (!pending) {
    return packed.data.byteLength + packed.valueOffsets.byteLength + bitmap;
  }
  const { dictionary, indexes, size } = pending;
  const stored = indexes.buffer.byteLength + dictionary.data.buffer.byteLength +
    dictionary.valueOffsets.buffer.byteLength +
    (dictionary.nullBitmap?.buffer.byteLength ?? 0);
  // An expanded byte buffer can still share the page with pending offsets.
  const data = pending.dataReady
    ? size + 192 + stored : Math.max(size, 192 + stored);
  return data + (packed.length + 1) * Int32Array.BYTES_PER_ELEMENT + bitmap;
}

function copyDictionaryBytes(
  dictionary: PackedUtf8,
  indexes: PackedDictionaryIndexes,
  size: number,
): Uint8Array {
  const data = new Uint8Array(size);
  copyDictionaryBytesTo(dictionary, indexes, data, 0);
  return data;
}

function copyDictionaryBytesTo(
  dictionary: PackedUtf8,
  indexes: PackedDictionaryIndexes,
  data: Uint8Array,
  output: number,
): void {
  const offsets = dictionary.valueOffsets;
  const dictionaryBytes = dictionary.data;
  for (let index = 0; index < indexes.length; index++) {
    const entry = indexes[index] ?? 0;
    let last = entry;
    // Consecutive entries already form a contiguous byte range.
    while (indexes[index + 1] === last + 1) {
      last++;
      index++;
    }
    const start = offsets[entry] ?? 0;
    const end = offsets[last + 1] ?? 0;
    if (end - start > 32) {
      data.set(dictionaryBytes.subarray(start, end), output);
      output += end - start;
    } else {
      for (let byte = start; byte < end; byte++) {
        data[output++] = dictionaryBytes[byte] ?? 0;
      }
    }
  }
}

export function packUtf8Dictionary(
  dictionary: PackedUtf8,
  indexes: PackedDictionaryIndexes,
  length: number,
  definitions: Uint8Array | Uint32Array | undefined,
  budget: number,
  format: 'Parquet' | 'ORC',
): PackedUtf8 | undefined {
  const nullCount = length - indexes.length;
  const bitmapSize = nullCount ? Math.ceil(length / 8) : 0;
  const dataBudget =
    budget - (length + 1) * Int32Array.BYTES_PER_ELEMENT - bitmapSize;
  if (dataBudget < 0) {
    return;
  }
  const nullBitmap = bitmapSize ? new Uint8Array(bitmapSize) : undefined;
  const defer = format === 'Parquet' && length >= 4096;
  const valueOffsets = defer ? undefined : new Int32Array(length + 1);
  const offsets = dictionary.valueOffsets;
  let size = 0;
  let index = 0;
  for (let row = 0; row < length; row++) {
    if (!nullBitmap || definitions?.[row]) {
      const entry = indexes[index++];
      if (entry === undefined || entry >= dictionary.length) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Invalid ${format} dictionary index`,
        );
      }
      size += (offsets[entry + 1] ?? 0) - (offsets[entry] ?? 0);
      if (size > dataBudget) {
        return;
      }
      if (nullBitmap) {
        const byte = row >>> 3;
        nullBitmap[byte] = (nullBitmap[byte] ?? 0) | (1 << (row & 7));
      }
    }
    if (valueOffsets) {
      valueOffsets[row + 1] = size;
    }
  }
  const shape = {
    length,
    nullCount,
    ...(nullBitmap && { nullBitmap }),
  };
  if (!valueOffsets) {
    return deferDictionaryPage(shape, dictionary, indexes, size);
  }
  return {
    ...shape, valueOffsets,
    data: copyDictionaryBytes(dictionary, indexes, size),
  };
}

export interface Utf8Span {
  // Fresh buffers that are safe to transfer to the Arrow batch.
  owned?: true;
  packed: PackedUtf8;
  start: number;
  end: number;
}

function validRowsBefore(bitmap: Uint8Array, row: number): number {
  const end = row >>> 3;
  const tail = (bitmap[end] ?? 0) & ((1 << (row & 7)) - 1);
  let count = countByteBits(tail);
  for (let byte = 0; byte < end; byte++) {
    count += countByteBits(bitmap[byte] ?? 0);
  }
  return count;
}

function copyDeferredDictionarySpan(
  pending: DeferredUtf8Dictionary,
  bitmap: Uint8Array | undefined,
  start: number,
  end: number,
): PackedUtf8 {
  const length = end - start;
  const nullBitmap = bitmap && validBitmap(length);
  const nullCount = bitmap && nullBitmap
    ? copyNullBits(bitmap, start, end, nullBitmap, 0) : 0;
  const first = bitmap ? validRowsBefore(bitmap, start) : start;
  const valueOffsets = dictionaryOffsets(pending, first, start, length, bitmap);
  const indexes = pending.indexes.subarray(first, first + length - nullCount);
  const data = copyDictionaryBytes(
    pending.dictionary, indexes, valueOffsets[length] ?? 0,
  );
  return {
    length, valueOffsets, data, nullCount,
    ...(nullCount && nullBitmap && { nullBitmap }),
  };
}

function copyUtf8Span(
  { packed, start, end }: Utf8Span,
  length: number,
): PackedUtf8 | undefined {
  const pending = deferredDictionaries.get(packed);
  if (pending && !pending.offsetsReady && !pending.dataReady &&
      start >= 0 && end <= packed.length) {
    return copyDeferredDictionarySpan(pending, packed.nullBitmap, start, end);
  }
  const from = packed.valueOffsets[start];
  const to = packed.valueOffsets[end];
  if (
    from === undefined ||
    to === undefined ||
    from < 0 ||
    to < from ||
    to > (pending?.size ?? packed.data.byteLength)
  ) {
    return;
  }
  const valueOffsets = new Int32Array(
    packed.valueOffsets.subarray(start, end + 1),
  );
  if (from) {
    for (let i = 0; i <= length; i++) {
      valueOffsets[i] = (valueOffsets[i] ?? 0) - from;
    }
  }
  const sourceBitmap = packed.nullBitmap;
  const nullBitmap = sourceBitmap && validBitmap(length);
  const nullCount =
    sourceBitmap && nullBitmap
      ? copyNullBits(sourceBitmap, start, end, nullBitmap, 0)
      : 0;
  let data: Uint8Array;
  if (pending && !pending.dataReady) {
    const first = sourceBitmap ? validRowsBefore(sourceBitmap, start) : start;
    const indexes = pending.indexes.subarray(first, first + length - nullCount);
    data = copyDictionaryBytes(pending.dictionary, indexes, to - from);
  } else {
    data = new Uint8Array(packed.data.subarray(from, to));
  }
  return {
    length,
    valueOffsets,
    data,
    nullCount,
    ...(nullCount && nullBitmap && { nullBitmap }),
  };
}

export function copyUtf8Spans(
  spans: readonly Utf8Span[],
  length: number,
): PackedUtf8 {
  const span = spans.length === 1 ? spans[0] : undefined;
  if (span && span.end - span.start === length) {
    if (span.owned && span.start === 0 && span.end === span.packed.length) {
      return span.packed;
    }
    const copy = copyUtf8Span(span, length);
    if (copy) {
      return copy;
    }
  }
  let size = 0;
  for (const { packed, start, end } of spans) {
    size += (packed.valueOffsets[end] ?? 0) - (packed.valueOffsets[start] ?? 0);
  }
  if (size > 0x7fffffff) {
    throw withIcebergErrorCode(
      new RangeError('Arrow column offsets exceed the signed 32-bit range'),
      'DATA_SIZE_LIMIT',
    );
  }
  const data = new Uint8Array(size);
  const valueOffsets = new Int32Array(length + 1);
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let row = 0;
  let offset = 0;
  for (const { packed, start, end } of spans) {
    const { valueOffsets: sourceOffsets, nullBitmap: sourceBitmap } = packed;
    const from = sourceOffsets[start] ?? 0;
    const to = sourceOffsets[end] ?? 0;
    const rows = end - start;
    let spanNulls = 0;
    if (sourceBitmap) {
      nullBitmap ??= validBitmap(length);
      spanNulls = copyNullBits(sourceBitmap, start, end, nullBitmap, row);
      nullCount += spanNulls;
    }
    const pending = deferredDictionaries.get(packed);
    if (pending && !pending.dataReady) {
      const first = sourceBitmap ? validRowsBefore(sourceBitmap, start) : start;
      const indexes = pending.indexes.subarray(first, first + rows - spanNulls);
      copyDictionaryBytesTo(pending.dictionary, indexes, data, offset);
    } else {
      data.set(packed.data.subarray(from, to), offset);
    }
    const rebase = offset - from;
    if (rebase === 0) {
      valueOffsets.set(sourceOffsets.subarray(start + 1, end + 1), row + 1);
    } else {
      for (let i = 1; i <= rows; i++) {
        valueOffsets[row + i] = (sourceOffsets[start + i] ?? 0) + rebase;
      }
    }
    row += rows;
    offset += to - from;
  }
  return {
    length,
    valueOffsets,
    data,
    nullCount,
    ...(nullCount && nullBitmap && { nullBitmap }),
  };
}
