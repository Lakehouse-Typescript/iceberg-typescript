import { requiredValue } from '../required-value.js';
import { vectorFromUtf8, type Field, type Vector } from 'arrow-typescript';
import { column } from './buffers.js';
import { IcebergError } from '../errors.js';
import { array, object } from '../metadata/schema/values.js';
import { mapEntries } from '../values/map.js';
import { copyUtf8Spans, packUtf8, writeOffset } from '../rows/packed-utf8.js';
import type { Utf8Span, validity } from '../rows/packed-utf8.js';
import type { NativeColumnPart } from '../rows/batches.js';
import type { NativeColumnBatch } from '../scan/output/index.js';
import { clearBit, copyNullBits, validBitmap }
  from '../rows/validity-bitmap.js';

type ArrowDataReader = (
  field: Field,
  values: NativeColumnBatch['columns'][string],
  signal?: AbortSignal,
) => Vector;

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
  field: Field,
  parts: readonly NativeColumnPart[],
  length: number,
): Vector {
  const type = field.type;
  if (typeof type !== 'object' || type.kind !== 'list' ||
      type.child.type !== 'utf8') {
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
  return column(type, { length, nullCount, nullBitmap }, valueOffsets, [
    vectorFromUtf8(copyUtf8Spans(spans, elements)),
  ]);
}

export function arrowPackedStruct(
  field: Field,
  parts: readonly NativeColumnPart[],
  length: number,
  read: ArrowDataReader,
  signal?: AbortSignal,
): Vector {
  const type = field.type;
  if (typeof type !== 'object' || type.kind !== 'struct') {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected packed struct for ${field.name}`,
    );
  }
  const children: {
    field: Field;
    parts: NativeColumnPart[];
  }[] = type.fields.map((child) => ({ field: child, parts: [] }));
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
  return column(type, { length, nullCount, nullBitmap }, undefined,
    children.map((child) =>
      read(child.field, { length, parts: child.parts }, signal),
    ),
  );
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
  field: Field,
  values: readonly unknown[],
  shape: ReturnType<typeof validity>,
  read: ArrowDataReader,
  signal?: AbortSignal,
): Vector | undefined {
  const { type } = field;
  if (typeof type !== 'object') {
    return undefined;
  }
  if (type.kind === 'struct') {
    const records = values.map((value) =>
      value == null ? undefined : object(value, field.name),
    );
    const children = type.fields.map((child) =>
      read(
        child,
        records.map((record) => record?.[child.name]),
        signal,
      ),
    );
    return column(type, shape, undefined, children);
  }
  if (type.kind === 'list' || type.kind === 'map') {
    const valueOffsets = new Int32Array(values.length + 1);
    const elements: unknown[] = [];
    const isMap = type.kind === 'map';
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
    const child = read(type.child, elements, signal);
    return column(type, shape, valueOffsets, [child]);
  }
}
