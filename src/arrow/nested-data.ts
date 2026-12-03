import { requiredValue } from '../required-value.js';
import { makeData, type Data } from 'apache-arrow/data';
import type { Field } from 'apache-arrow/schema';
import { List, Map_, Struct, Utf8 } from 'apache-arrow/type';
import { IcebergError } from '../errors.js';
import { array, object } from '../metadata/schema/values.js';
import { mapEntries } from '../values/map.js';
import { copyUtf8Spans, packUtf8, writeOffset } from '../rows/packed-utf8.js';
import type { Utf8Span, validity } from '../rows/packed-utf8.js';
import type { NativeColumnPart } from '../rows/batches.js';
import type { NativeColumnBatch } from '../scan/output/index.js';
import { clearBit, copyNullBits, validBitmap }
  from '../rows/validity-bitmap.js';
import type { ArrowColumns, ArrowValueType } from './schema.js';

type ArrowDataReader = (
  field: Field<ArrowValueType>,
  values: NativeColumnBatch['columns'][string],
  signal?: AbortSignal,
) => Data<ArrowValueType>;

function isDecodedPart(part: NativeColumnPart): part is readonly unknown[] {
  return !(
    part instanceof Int32Array ||
    part instanceof BigInt64Array ||
    'intValues' in part ||
    'selectedInt32' in part ||
    'spans' in part ||
    'lists' in part ||
    'struct' in part
  );
}

function appendListElements(
  elements: unknown[],
  value: unknown,
  name: string,
): void {
  for (const item of array(value, name)) {
    elements.push(item);
  }
}

export function arrowUtf8List(
  field: Field<ArrowValueType>,
  parts: readonly NativeColumnPart[],
  length: number,
): Data<ArrowValueType> {
  const type = field.type;
  const childType = type.children[0]?.type;
  if (!(type instanceof List) || !(childType instanceof Utf8)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected packed list for ${field.name}`,
    );
  }
  const valueOffsets = new Int32Array(length + 1);
  const spans: Utf8Span[] = [];
  let index = 0;
  let elements = 0;
  let nullCount = 0;
  let nullBitmap: Uint8Array | undefined;
  for (const part of parts) {
    if ('lists' in part) {
      for (const { packed, start, end } of part.lists) {
        const first = requiredValue(
          packed.valueOffsets[start],
          'Arrow list start offset at row ' + start,
        );
        const last = requiredValue(
          packed.valueOffsets[end],
          'Arrow list end offset at row ' + end,
        );
        if (last > first) {
          spans.push({ packed: packed.elements, start: first, end: last });
        }
        if (packed.nullBitmap) {
          nullBitmap ??= validBitmap(length);
          nullCount += copyNullBits(
            packed.nullBitmap,
            start,
            end,
            nullBitmap,
            index,
          );
        }
        const rebase = elements - first;
        for (let row = start + 1; row <= end; row++) {
          writeOffset(
            valueOffsets,
            ++index,
            requiredValue(
              packed.valueOffsets[row],
              'Arrow list element offset at row ' + row,
            ) + rebase,
          );
        }
        elements += last - first;
      }
    } else {
      if (!isDecodedPart(part)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Unexpected values for ${field.name}`,
        );
      }
      const unpacked: unknown[] = [];
      for (const value of part) {
        if (value == null) {
          nullBitmap ??= validBitmap(length);
          clearBit(nullBitmap, index);
          nullCount++;
        } else {
          appendListElements(unpacked, value, field.name);
        }
        writeOffset(valueOffsets, ++index, elements + unpacked.length);
      }
      const packed = packUtf8(unpacked, field.name);
      if (packed.length) {
        spans.push({ packed, start: 0, end: packed.length });
      }
      elements += packed.length;
    }
  }
  return makeData<List<ArrowValueType>>({
    type,
    length,
    valueOffsets,
    nullCount,
    ...(nullCount && nullBitmap && { nullBitmap }),
    child: makeData({ type: childType, ...copyUtf8Spans(spans, elements) }),
  });
}

export function arrowPackedStruct(
  field: Field<ArrowValueType>,
  parts: readonly NativeColumnPart[],
  length: number,
  read: ArrowDataReader,
  signal?: AbortSignal,
): Data<ArrowValueType> {
  const type = field.type;
  if (!(type instanceof Struct)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected packed struct for ${field.name}`,
    );
  }
  const children: {
    field: Field<ArrowValueType>;
    parts: NativeColumnPart[];
  }[] = type.children.map((child) => ({ field: child, parts: [] }));
  let offset = 0;
  let nullCount = 0;
  let nullBitmap: Uint8Array | undefined;
  for (const part of parts) {
    if ('struct' in part) {
      for (const [index, child] of children.entries()) {
        const values = part.struct[index];
        if (!values) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Missing packed struct field ${child.field.name}`,
          );
        }
        child.parts.push(values);
      }
      if (part.nullBitmap) {
        nullBitmap ??= validBitmap(length);
        nullCount += copyNullBits(
          part.nullBitmap,
          0,
          part.length,
          nullBitmap,
          offset,
        );
      }
    } else {
      if (!isDecodedPart(part)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Unexpected values for ${field.name}`,
        );
      }
      const records = part.map((value, index) => {
        if (value != null) {
          return object(value, field.name);
        }
        nullBitmap ??= validBitmap(length);
        clearBit(nullBitmap, offset + index);
        nullCount++;
        return undefined;
      });
      for (const child of children) {
        child.parts.push(records.map((value) => value?.[child.field.name]));
      }
    }
    offset += part.length;
  }
  return makeData<Struct<ArrowColumns>>({
    type,
    length,
    nullCount,
    ...(nullCount && nullBitmap && { nullBitmap }),
    children: children.map((child) =>
      read(child.field, { length, parts: child.parts }, signal),
    ),
  });
}

function appendMapEntries(
  elements: unknown[],
  value: unknown,
  name: string,
): void {
  const entries = mapEntries(value);
  if (!entries) {
    throw new IcebergError('CORRUPT_DATA', `Expected map for ${name}`);
  }
  for (const [key, item] of entries) {
    elements.push({ key, value: item });
  }
}

export function arrowNestedData(
  field: Field<ArrowValueType>,
  values: readonly unknown[],
  shape: ReturnType<typeof validity>,
  read: ArrowDataReader,
  signal?: AbortSignal,
): Data<ArrowValueType> | undefined {
  const { type } = field;
  if (type instanceof Struct) {
    const records = values.map((value) =>
      value == null ? undefined : object(value, field.name),
    );
    const children = field.type.children.map((child) =>
      read(
        child,
        records.map((record) => record?.[child.name]),
        signal,
      ),
    );
    return makeData<Struct<ArrowColumns>>({ type, ...shape, children });
  }
  if (type instanceof List || type instanceof Map_) {
    const valueOffsets = new Int32Array(values.length + 1);
    const elements: unknown[] = [];
    const isMap = type instanceof Map_;
    values.forEach((value, i) => {
      if (value != null) {
        if (isMap) {
          appendMapEntries(elements, value, field.name);
        } else {
          appendListElements(elements, value, field.name);
        }
      }
      writeOffset(valueOffsets, i + 1, elements.length);
    });
    const element = requiredValue(
      field.type.children[0],
      'Arrow nested child field for ' + field.name,
    );
    const child = read(element, elements, signal);
    const buffers = { ...shape, valueOffsets, child };
    return type instanceof Map_
      ? makeData<Map_<ArrowValueType, ArrowValueType>>({ type, ...buffers })
      : makeData<List<ArrowValueType>>({ type, ...buffers });
  }
}
