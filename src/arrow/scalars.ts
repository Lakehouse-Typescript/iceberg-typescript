import { requiredValue } from '../required-value.js';
import { arrowIcebergType } from './metadata.js';
import { makeData, type Data } from 'apache-arrow/data';
import type { Field } from 'apache-arrow/schema';
import {
  Bool,
  DateDay,
  Float32,
  Float64,
  Int32,
  Int64,
  Null,
  TimeMicrosecond,
  TimestampMicrosecond,
  TimestampNanosecond,
} from 'apache-arrow/type';
import { asLong } from '../metadata/schema/values.js';
import type { validity } from '../rows/packed-utf8.js';
import { parseDate, parseTime, primitiveValue } from '../values/index.js';
import { parseTimestampForWrite } from '../values/temporal.js';
import { setBit } from '../rows/validity-bitmap.js';
import type { ArrowValueType } from './schema.js';

export function arrowScalarData(
  field: Field<ArrowValueType>,
  values: readonly unknown[],
  shape: ReturnType<typeof validity>,
): Data<ArrowValueType> | undefined {
  const { type } = field;
  if (type instanceof Null) {
    return makeData({ type, length: shape.length });
  }
  if (type instanceof Bool) {
    const data = new Uint8Array(Math.ceil(values.length / 8));
    values.forEach((value, i) => {
      if (value === true) {
        setBit(data, i);
      }
    });
    return makeData({ type, ...shape, data });
  }
  if (type instanceof Int32) {
    const data = new Int32Array(values.length);
    for (let index = 0; index < values.length; index++) {
      const value = values[index];
      data[index] =
        typeof value === 'number' && (value | 0) === value
          ? value
          : primitiveValue('int', value ?? 0);
    }
    return makeData({ type, ...shape, data });
  }
  if (type instanceof Int64) {
    const data = new BigInt64Array(values.length);
    for (let index = 0; index < values.length; index++) {
      data[index] = asLong(values[index] ?? 0n, field.name);
    }
    return makeData({ type, ...shape, data });
  }
  if (type instanceof Float32 || type instanceof Float64) {
    const data = new type.ArrayType(values.length);
    const kind = type instanceof Float32 ? 'float' : 'double';
    for (let index = 0; index < values.length; index++) {
      const value = values[index];
      data[index] =
        typeof value === 'number' ? value : primitiveValue(kind, value ?? 0);
    }
    return makeData({ type, ...shape, data });
  }
  if (type instanceof DateDay) {
    return makeData({
      type,
      ...shape,
      data: Int32Array.from(values, (value) =>
        value == null ? 0 : parseDate(value),
      ),
    });
  }
  if (type instanceof TimeMicrosecond) {
    return makeData({
      type,
      ...shape,
      data: BigInt64Array.from(values, (value) =>
        value == null ? 0n : parseTime(value),
      ),
    });
  }
  if (
    type instanceof TimestampMicrosecond ||
    type instanceof TimestampNanosecond
  ) {
    const icebergType = requiredValue(
      field.metadata.get(arrowIcebergType),
      'Iceberg timestamp type metadata for field ' + field.name,
    );
    const data = BigInt64Array.from(values, (value) =>
      value == null ? 0n : parseTimestampForWrite(icebergType, value),
    );
    return makeData({ type, ...shape, data });
  }
}
