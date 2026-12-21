import {
  requiredIndexedValue,
  requiredValue,
} from '../required-value.js';
import { Data, makeData } from 'apache-arrow/data';
import type { Field } from 'apache-arrow/schema';
import {
  Dictionary, Int32, Int64, List, Struct, Utf8,
} from 'apache-arrow/type';
import { Vector } from 'apache-arrow/vector';
import { IcebergError } from '../errors.js';
import { asLong, isArray, string } from '../metadata/schema/values.js';
import {
  copyUtf8Spans,
  deferredUtf8Backing,
  packUtf8,
  validity,
  writeOffset,
} from '../rows/packed-utf8.js';
import {
  clearBit, copyNullBits, validBitmap, validRowsBefore,
} from '../rows/validity-bitmap.js';
import type { Utf8Span } from '../rows/packed-utf8.js';
import { copyUtf8DictionaryEntries } from '../rows/packed-utf8-dictionary.js';
import type {
  NativeColumnPart,
  NullableInt32Slice,
  SelectedInt32Slice,
} from '../rows/batches.js';
import type { NativeColumnBatch } from '../scan/output/index.js';
import { arrowBinaryData } from './binary-data.js';
import { arrowIntData, arrowIntParts } from './integers.js';
import {
  arrowNestedData,
  arrowPackedStruct,
  arrowUtf8List,
} from './nested-data.js';
import { arrowScalarData } from './scalars.js';
import type { ArrowValueType } from './schema.js';

type NativeInt32Values =
  | Int32Array
  | NullableInt32Slice
  | SelectedInt32Slice;

function isNativeInt32Values(
  values: NativeColumnBatch['columns'][string],
): values is NativeInt32Values {
  return values instanceof Int32Array ||
    'intValues' in values ||
    'selectedInt32' in values;
}

function arrowUtf8Parts(
  type: Utf8 | Dictionary,
  parts: readonly NativeColumnPart[],
  length: number,
  name: string,
): Data<ArrowValueType> {
  const onlyPart = parts.length === 1 ? parts[0] : undefined;
  if (
    type instanceof Dictionary &&
    onlyPart &&
    isArray(onlyPart) &&
    onlyPart.length === length
  ) {
    return encodeUtf8Dictionary(type, onlyPart, name);
  }
  const spans: Utf8Span[] = [];
  for (const part of parts) {
    if ('spans' in part) {
      for (const span of part.spans) {
        spans.push(span);
      }
      continue;
    }
    if (
      part instanceof Int32Array ||
      part instanceof BigInt64Array ||
      'intValues' in part ||
      'selectedInt32' in part ||
      'lists' in part ||
      'struct' in part
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected physical integers for Arrow field ${name}`,
      );
    }
    spans.push({ packed: packUtf8(part, name), start: 0, end: part.length });
  }
  if (type instanceof Dictionary) {
    return arrowUtf8Dictionary(type, spans, length);
  }
  return makeData({ type, ...copyUtf8Spans(spans, length) });
}

function copyPackedUtf8(packed: ReturnType<typeof copyUtf8Spans>) {
  return {
    length: packed.length,
    nullCount: packed.nullCount,
    valueOffsets: new Int32Array(packed.valueOffsets),
    data: new Uint8Array(packed.data),
    ...(packed.nullBitmap && {
      nullBitmap: new Uint8Array(packed.nullBitmap),
    }),
  };
}

function dictionaryData(
  type: Dictionary,
  dictionary: ReturnType<typeof copyUtf8Spans>,
  indexes: Uint32Array,
  nullCount: number,
  nullBitmap?: Uint8Array,
): Data<ArrowValueType> {
  const values = new Vector([
    makeData({ type: new Utf8(), ...dictionary }),
  ]);
  return new Data<ArrowValueType>(
    type,
    0,
    indexes.length,
    nullCount,
    [undefined, indexes, nullBitmap ?? new Uint8Array(0)],
    [],
    values,
  );
}

function encodeUtf8Dictionary(
  type: Dictionary,
  values: readonly unknown[],
  name: string,
): Data<ArrowValueType> {
  const entries = new Map<string, number>();
  const dictionary: string[] = [];
  const indexes = new Uint32Array(values.length);
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  for (let row = 0; row < values.length; row++) {
    const value = values[row];
    if (value == null) {
      clearBit(nullBitmap ??= validBitmap(values.length), row);
      nullCount++;
      continue;
    }
    let text = string(value, name);
    let index = entries.get(text);
    if (index === undefined) {
      if (!text.isWellFormed()) {
        text = text.toWellFormed();
        index = entries.get(text);
      }
      if (index === undefined) {
        index = dictionary.length;
        entries.set(text, index);
        dictionary.push(text);
      }
    }
    indexes[row] = index;
  }
  return dictionaryData(
    type, packUtf8(dictionary, name), indexes, nullCount, nullBitmap,
  );
}

function encodePackedUtf8Dictionary(
  type: Dictionary,
  packed: ReturnType<typeof copyUtf8Spans>,
): Data<ArrowValueType> {
  const bytes = packed.data;
  // Latin-1 maps each byte to one code unit, preserving UTF-8 bytes as keys.
  const keys = Buffer.from(
    packed.data.buffer, packed.data.byteOffset, packed.data.byteLength,
  ).toString('latin1');
  const rows = new Uint32Array(packed.length);
  const offsets = new Int32Array(packed.length + 1);
  const entries = new Map<string, number>();
  const indexes = new Uint32Array(packed.length);
  let count = 0;
  let size = 0;
  for (let row = 0; row < packed.length; row++) {
    if (
      packed.nullBitmap &&
      !((packed.nullBitmap[row >>> 3] ?? 0) & (1 << (row & 7)))
    ) {
      continue;
    }
    const start = requiredIndexedValue(
      packed.valueOffsets, row, 'Packed UTF-8 start offset',
    );
    const end = requiredIndexedValue(
      packed.valueOffsets, row + 1, 'Packed UTF-8 end offset',
    );
    const key = keys.slice(start, end);
    let index = entries.get(key);
    if (index === undefined) {
      index = count++;
      entries.set(key, index);
      rows[index] = row;
      size += end - start;
      writeOffset(offsets, count, size);
    }
    indexes[row] = index;
  }
  const data = new Uint8Array(size);
  for (let index = 0; index < count; index++) {
    const row = requiredIndexedValue(rows, index, 'UTF-8 dictionary row');
    const start = requiredIndexedValue(
      packed.valueOffsets, row, 'Packed UTF-8 start offset',
    );
    const end = requiredIndexedValue(
      packed.valueOffsets, row + 1, 'Packed UTF-8 end offset',
    );
    const destination = requiredIndexedValue(
      offsets, index, 'UTF-8 dictionary destination offset',
    );
    if (end - start > 64) {
      data.set(bytes.subarray(start, end), destination);
    } else {
      for (let source = start, target = destination;
        source < end;
        source++, target++) {
        data[target] = requiredIndexedValue(
          bytes, source, 'UTF-8 dictionary source byte',
        );
      }
    }
  }
  const dictionary = {
    length: count, nullCount: 0, data,
    valueOffsets: count === packed.length
      ? offsets : offsets.slice(0, count + 1),
  };
  return dictionaryData(
    type,
    dictionary,
    indexes,
    packed.nullCount,
    packed.nullBitmap && new Uint8Array(packed.nullBitmap),
  );
}

function arrowUtf8Dictionary(
  type: Dictionary,
  spans: readonly Utf8Span[],
  length: number,
): Data<ArrowValueType> {
  const span = spans.length === 1 ? spans[0] : undefined;
  if (
    span && span.start >= 0 && span.end <= span.packed.length &&
    span.end - span.start === length
  ) {
    const backing = deferredUtf8Backing(span.packed);
    if (backing) {
      if (length < span.packed.length) {
        return slicedUtf8Dictionary(type, span, length, backing);
      }
      const { packed } = span;
      const indexes = new Uint32Array(length);
      if (packed.nullBitmap) {
        let source = 0;
        const bitmap = packed.nullBitmap;
        for (let row = 0; row < length; row++) {
          const valid = ((bitmap[row >>> 3] ?? 0) >>> (row & 7)) & 1;
          indexes[row] = (backing.indexes[source] ?? 0) * valid;
          source += valid;
        }
      } else {
        indexes.set(backing.indexes);
      }
      return dictionaryData(
        type,
        copyPackedUtf8(backing.dictionary),
        indexes,
        packed.nullCount,
        packed.nullBitmap && new Uint8Array(packed.nullBitmap),
      );
    }
  }
  return encodePackedUtf8Dictionary(type, copyUtf8Spans(spans, length));
}

function slicedUtf8Dictionary(
  type: Dictionary,
  { packed, start, end }: Utf8Span,
  length: number,
  backing: NonNullable<ReturnType<typeof deferredUtf8Backing>>,
): Data<ArrowValueType> {
  const { dictionary } = backing;
  const bitmap = packed.nullBitmap;
  const nullBitmap = bitmap && validBitmap(length);
  const nullCount = bitmap && nullBitmap
    ? copyNullBits(bitmap, start, end, nullBitmap, 0) : 0;
  const indexes = new Uint32Array(length);
  const dictionaryLength = dictionary.length;
  // Keep the lookup proportional to the slice for large dictionaries.
  const lookup = dictionaryLength <= length * 2
    ? new Uint32Array(dictionaryLength) : undefined;
  const sparseLookup = lookup ? undefined : new Map<number, number>();
  const entries = new Uint32Array(Math.min(length, dictionaryLength));
  let used = 0;
  let source = bitmap ? validRowsBefore(bitmap, start) : start;
  // One-based lookup values reserve zero for entries outside the slice.
  for (let row = 0; row < length; row++) {
    if (nullBitmap && !((nullBitmap[row >>> 3] ?? 0) & (1 << (row & 7)))) {
      continue;
    }
    const entry = requiredValue(
      backing.indexes[source++], 'dictionary index',
    );
    let index = lookup?.[entry] ?? sparseLookup?.get(entry) ?? 0;
    if (!index) {
      entries[used++] = entry;
      index = used;
      if (lookup) {
        lookup[entry] = index;
      } else {
        sparseLookup?.set(entry, index);
      }
    }
    indexes[row] = index - 1;
  }
  return dictionaryData(
    type, copyUtf8DictionaryEntries(dictionary, entries.subarray(0, used)),
    indexes, nullCount, nullBitmap,
  );
}

function arrowLongParts(
  type: Int64, parts: readonly NativeColumnPart[], length: number, name: string,
): Data<ArrowValueType> {
  const data = new BigInt64Array(length);
  let offset = 0;
  let nullCount = 0;
  let nullBitmap: Uint8Array | undefined;
  for (const part of parts) {
    if (part instanceof BigInt64Array) {
      data.set(part, offset);
      offset += part.length;
    } else if (isArray(part)) {
      for (const value of part) {
        if (value == null) {
          clearBit(nullBitmap ??= validBitmap(length), offset);
          nullCount++;
        } else {
          data[offset] = asLong(value, name);
        }
        offset++;
      }
    } else {
      throw new IcebergError('CORRUPT_DATA', `Unexpected longs for ${name}`);
    }
  }
  return makeData({
    type, length, nullCount, data, ...(nullBitmap && { nullBitmap }),
  });
}

function arrowParts(
  field: Field<ArrowValueType>,
  parts: readonly NativeColumnPart[],
  length: number,
  signal?: AbortSignal,
): Data<ArrowValueType> {
  const { type, name } = field;
  if (type instanceof List) {
    return arrowUtf8List(field, parts, length);
  }
  if (type instanceof Struct) {
    return arrowPackedStruct(field, parts, length, arrowData, signal);
  }
  if (type instanceof Utf8) {
    return arrowUtf8Parts(type, parts, length, name);
  }
  if (type instanceof Dictionary && type.dictionary instanceof Utf8) {
    return arrowUtf8Parts(type, parts, length, name);
  }
  if (type instanceof Int32) {
    return arrowIntParts(type, parts, length, name);
  }
  if (type instanceof Int64) {
    return arrowLongParts(type, parts, length, name);
  }
  throw new IcebergError(
    'CORRUPT_DATA',
    `Unexpected physical values for Arrow field ${name}`,
  );
}

export function arrowData(
  field: Field<ArrowValueType>,
  values: NativeColumnBatch['columns'][string],
  signal?: AbortSignal,
): Data<ArrowValueType> {
  signal?.throwIfAborted();
  const { type, name } = field;
  if (values instanceof BigInt64Array) {
    if (!(type instanceof Int64)) {
      throw new IcebergError('CORRUPT_DATA', `Unexpected longs for ${name}`);
    }
    return new Data(type, 0, values.length, 0, [
      undefined, values, new Uint8Array(0),
    ]);
  }
  if (isNativeInt32Values(values)) {
    return arrowIntData(field, values);
  }
  if ('spans' in values) {
    if (type instanceof Dictionary && type.dictionary instanceof Utf8) {
      return arrowUtf8Dictionary(type, values.spans, values.length);
    }
    if (!(type instanceof Utf8)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected physical strings for Arrow field ${name}`,
      );
    }
    return makeData({ type, ...copyUtf8Spans(values.spans, values.length) });
  }
  if ('lists' in values) {
    return arrowUtf8List(field, [values], values.length);
  }
  if ('struct' in values) {
    return arrowPackedStruct(field, [values], values.length, arrowData, signal);
  }
  if ('parts' in values) {
    return arrowParts(field, values.parts, values.length, signal);
  }
  if (type instanceof Utf8) {
    return makeData({ type, ...packUtf8(values, name) });
  }
  if (type instanceof Dictionary && type.dictionary instanceof Utf8) {
    return encodeUtf8Dictionary(type, values, name);
  }
  const shape = validity(values);
  const data = arrowScalarData(field, values, shape)
    ?? arrowBinaryData(field, values, shape)
    ?? arrowNestedData(field, values, shape, arrowData, signal);
  if (data) {
    return data;
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Unsupported Arrow data type ${type}`,
  );
}

export function arrowDataWriter(
  field: Field<ArrowValueType>,
): (
  values: NativeColumnBatch['columns'][string], signal?: AbortSignal,
) => Data<ArrowValueType> {
  const { type } = field;
  if (type instanceof Int32) {
    return (values, signal) => {
      signal?.throwIfAborted();
      if (isNativeInt32Values(values)) {
        return arrowIntData(field, values);
      }
      return arrowData(field, values, signal);
    };
  }
  if (type instanceof Dictionary && type.dictionary instanceof Utf8) {
    const dictionaryType = type;
    return (values, signal) => {
      signal?.throwIfAborted();
      if ('spans' in values) {
        return arrowUtf8Dictionary(
          dictionaryType, values.spans, values.length,
        );
      }
      return arrowData(field, values, signal);
    };
  }
  if (type instanceof Utf8) {
    return (values, signal) => {
      signal?.throwIfAborted();
      if ('spans' in values) {
        return makeData({
          type,
          ...copyUtf8Spans(values.spans, values.length),
        });
      }
      return arrowData(field, values, signal);
    };
  }
  if (type instanceof Int64) {
    return (values, signal) => {
      signal?.throwIfAborted();
      if (values instanceof BigInt64Array) {
        return new Data(type, 0, values.length, 0, [
          undefined, values, new Uint8Array(0),
        ]);
      }
      return arrowData(field, values, signal);
    };
  }
  return (values, signal) => arrowData(field, values, signal);
}
