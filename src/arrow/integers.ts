import { requiredValue } from '../required-value.js';
import { makeData, type Data } from 'apache-arrow/data';
import type { Field } from 'apache-arrow/schema';
import { Int32 } from 'apache-arrow/type';
import { IcebergError } from '../errors.js';
import type {
  NativeColumnPart,
  NullableInt32Slice,
  SelectedInt32Slice,
} from '../rows/batches.js';
import { primitiveValue } from '../values/index.js';
import { clearBit, copyNullBits, validBitmap }
  from '../rows/validity-bitmap.js';
import type { ArrowValueType } from './schema.js';

function copySelectedInts(
  destination: Int32Array,
  offset: number,
  { selectedInt32, mask, length }: SelectedInt32Slice,
): void {
  const end = offset + length;
  // Deleted rows leave the output index in place so the next visible row
  // overwrites them.
  for (let row = 0; offset < end; row++) {
    destination[offset] = requiredValue(
      selectedInt32[row],
      'selected Arrow integer at row ' + row,
    );
    offset += 1 - requiredValue(mask[row], 'Arrow row-selection mask');
  }
}

export function arrowIntData(
  field: Field<ArrowValueType>,
  values: Int32Array | NullableInt32Slice | SelectedInt32Slice,
): Data<ArrowValueType> {
  const { type } = field;
  if (!(type instanceof Int32)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected physical integers for Arrow field ${field.name}`,
    );
  }
  if (values instanceof Int32Array) {
    return makeData({
      type,
      length: values.length,
      nullCount: 0,
      data: values,
    });
  }
  if ('intValues' in values) {
    const { length, nullBitmap, nullCount, intValues: data } = values;
    return makeData({
      type,
      length,
      nullCount,
      data,
      ...(nullBitmap && { nullBitmap }),
    });
  }
  const data = new Int32Array(values.length);
  copySelectedInts(data, 0, values);
  return makeData({ type, length: values.length, nullCount: 0, data });
}

interface IntBuffer {
  data: Int32Array;
  nullCount: number;
  nullBitmap?: Uint8Array;
}

function copyDecodedInts(
  part: readonly unknown[],
  target: IntBuffer,
  offset: number,
): void {
  const { data } = target;
  for (let index = 0; index < part.length; index++) {
    const value = part[index];
    if (value == null) {
      target.nullCount++;
      target.nullBitmap ??= validBitmap(data.length);
      clearBit(target.nullBitmap, offset + index);
    } else {
      data[offset + index] =
        typeof value === 'number' && (value | 0) === value
          ? value
          : primitiveValue('int', value);
    }
  }
}

export function arrowIntParts(
  type: Int32,
  parts: readonly NativeColumnPart[],
  length: number,
  name: string,
): Data<ArrowValueType> {
  if (parts.every((part) => part instanceof Int32Array)) {
    const data = new Int32Array(length);
    let offset = 0;
    for (const part of parts) {
      data.set(part, offset);
      offset += part.length;
    }
    return makeData({ type, length, nullCount: 0, data });
  }
  const data = new Int32Array(length);
  const target: IntBuffer = { data, nullCount: 0 };
  let offset = 0;
  for (const part of parts) {
    if (part instanceof BigInt64Array ||
        'spans' in part || 'lists' in part || 'struct' in part) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected values for Arrow field ${name}`,
      );
    }
    if (part instanceof Int32Array) {
      data.set(part, offset);
    } else if ('selectedInt32' in part) {
      copySelectedInts(data, offset, part);
    } else if ('intValues' in part) {
      data.set(part.intValues, offset);
      const bitmap = part.nullBitmap;
      if (bitmap) {
        const nulls = target.nullBitmap ??= validBitmap(length);
        target.nullCount += copyNullBits(bitmap, 0, part.length, nulls, offset);
      }
    } else {
      copyDecodedInts(part, target, offset);
    }
    offset += part.length;
  }
  const { nullCount, nullBitmap } = target;
  return makeData({
    type,
    length,
    nullCount,
    data,
    ...(nullCount && nullBitmap && { nullBitmap }),
  });
}
