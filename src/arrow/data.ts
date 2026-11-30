import { Data, makeData } from 'apache-arrow/data';
import type { Field } from 'apache-arrow/schema';
import { Int32, Int64, List, Struct, Utf8 } from 'apache-arrow/type';
import { IcebergError } from '../errors.js';
import { asLong, isArray } from '../metadata/values.js';
import { copyUtf8Spans, packUtf8, validity } from '../rows/packed-utf8.js';
import { clearBit, validBitmap } from '../rows/validity-bitmap.js';
import type { Utf8Span } from '../rows/packed-utf8.js';
import type { NativeColumnPart } from '../rows/batches.js';
import type { NativeColumnBatch } from '../scan/output.js';
import { arrowBinaryData } from './binary-data.js';
import { arrowIntData, arrowIntParts } from './integers.js';
import {
  arrowNestedData,
  arrowPackedStruct,
  arrowUtf8List,
} from './nested-data.js';
import { arrowScalarData } from './scalars.js';
import type { ArrowValueType } from './schema.js';

function arrowUtf8Parts(
  type: Utf8,
  parts: readonly NativeColumnPart[],
  length: number,
  name: string,
): Data<ArrowValueType> {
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
  return makeData({ type, ...copyUtf8Spans(spans, length) });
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
  if (
    values instanceof Int32Array ||
    'intValues' in values ||
    'selectedInt32' in values
  ) {
    return arrowIntData(field, values);
  }
  if ('spans' in values) {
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
