import { withIcebergErrorCode, IcebergError } from '../errors.js';
import {
  copyNullBits, validBitmap, validRowsBefore,
} from './validity-bitmap.js';
import { requiredIndexedValue, requiredValue } from '../required-value.js';
import type { PackedUtf8 } from './packed-utf8.js';

function utf8ValueAt<T>(
  values: ArrayLike<T>, index: number, context: string,
): NonNullable<T> {
  return requiredIndexedValue(values, index, `UTF-8 ${context}`);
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
    if (
      !bitmap ||
      (utf8ValueAt(bitmap, position >>> 3, 'dictionary validity byte') &
        (1 << (position & 7)))
    ) {
      const indexOffset = index++;
      const entry = utf8ValueAt(indexes, indexOffset, 'dictionary index');
      size += utf8ValueAt(offsets, entry + 1, 'dictionary end offset') -
        utf8ValueAt(offsets, entry, 'dictionary start offset');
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

export function copyUtf8DictionaryEntries(
  dictionary: PackedUtf8,
  entries: Uint32Array,
): PackedUtf8 {
  const { length } = entries;
  const valueOffsets = new Int32Array(length + 1);
  const offsets = dictionary.valueOffsets;
  let size = 0;
  for (let index = 0; index < length; index++) {
    const entry = utf8ValueAt(entries, index, 'selected dictionary entry');
    size += utf8ValueAt(offsets, entry + 1, 'dictionary end offset') -
      utf8ValueAt(offsets, entry, 'dictionary start offset');
    valueOffsets[index + 1] = size;
  }
  return {
    length, valueOffsets, nullCount: 0,
    data: copyDictionaryBytes(dictionary, entries, size),
  };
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
    const entry = utf8ValueAt(indexes, index, 'dictionary index');
    let last = entry;
    // Consecutive entries already form a contiguous byte range.
    while (indexes[index + 1] === last + 1) {
      last++;
      index++;
    }
    const start = utf8ValueAt(offsets, entry, 'dictionary start offset');
    const end = utf8ValueAt(offsets, last + 1, 'dictionary end offset');
    if (end - start > 32) {
      data.set(dictionaryBytes.subarray(start, end), output);
      output += end - start;
    } else {
      for (let byte = start; byte < end; byte++) {
        data[output++] = utf8ValueAt(
          dictionaryBytes, byte, 'dictionary data byte',
        );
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
  const entrySizes = new Uint32Array(dictionary.length);
  for (let entry = 0; entry < dictionary.length; entry++) {
    entrySizes[entry] =
      utf8ValueAt(offsets, entry + 1, 'dictionary end offset') -
      utf8ValueAt(offsets, entry, 'dictionary start offset');
  }
  let size = 0;
  let index = 0;
  if (!nullBitmap) {
    for (let row = 0; row < length; row++) {
      const entry = indexes[index++];
      if (entry === undefined || entry >= dictionary.length) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Invalid ${format} dictionary index`,
        );
      }
      size += requiredValue(
        entrySizes[entry], 'UTF-8 dictionary entry size',
      );
      if (size > dataBudget) {
        return;
      }
      if (valueOffsets) {
        valueOffsets[row + 1] = size;
      }
    }
  } else {
    for (let row = 0; row < length; row++) {
      if (definitions?.[row]) {
        const entry = indexes[index++];
        if (entry === undefined || entry >= dictionary.length) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Invalid ${format} dictionary index`,
          );
        }
        size += requiredValue(
          entrySizes[entry], 'UTF-8 dictionary entry size',
        );
        if (size > dataBudget) {
          return;
        }
        const byte = row >>> 3;
        nullBitmap[byte] = requiredValue(
          nullBitmap[byte], 'UTF-8 dictionary validity byte',
        ) | (1 << (row & 7));
      }
      if (valueOffsets) {
        valueOffsets[row + 1] = size;
      }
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
    pending.dictionary,
    indexes,
    utf8ValueAt(valueOffsets, length, 'span end offset'),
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
      valueOffsets[i] =
        utf8ValueAt(valueOffsets, i, 'copied value offset') - from;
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
    size += utf8ValueAt(packed.valueOffsets, end, 'span end offset') -
      utf8ValueAt(packed.valueOffsets, start, 'span start offset');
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
    const from = utf8ValueAt(sourceOffsets, start, 'span start offset');
    const to = utf8ValueAt(sourceOffsets, end, 'span end offset');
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
        valueOffsets[row + i] =
          utf8ValueAt(sourceOffsets, start + i, 'source value offset') +
          rebase;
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
