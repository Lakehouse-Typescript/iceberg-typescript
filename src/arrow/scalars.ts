import { requiredValue } from '../required-value.js';
import { arrowIcebergType } from './metadata.js';
import { Vector, type Field } from 'arrow-typescript';
import { column } from './buffers.js';
import { asLong } from '../metadata/schema/values.js';
import { IcebergError } from '../errors.js';
import type { validity } from '../rows/packed-utf8.js';
import { parseDate, parseTime, primitiveValue } from '../values/index.js';
import { parseTimestampForWrite } from '../values/temporal.js';
import { float16Bits } from '../values/vector.js';
import { setBit } from '../rows/validity-bitmap.js';

function arrowFloat16Data(
  type: 'float16',
  name: string,
  values: readonly unknown[],
  shape: ReturnType<typeof validity>,
): Vector {
  const data = new Uint16Array(values.length);
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    const number = typeof value === 'number'
      ? value : primitiveValue('float', value ?? 0);
    const bits = float16Bits(number);
    if (bits === undefined) {
      throw new IcebergError('CORRUPT_DATA', `Invalid float16 in ${name}`);
    }
    data[index] = bits;
  }
  return column(type, shape, data);
}

const integerArrays = { int8: Int8Array, int16: Int16Array, int32: Int32Array };

function integerData(
  type: keyof typeof integerArrays,
  values: readonly unknown[],
  shape: ReturnType<typeof validity>,
) {
  const data = new integerArrays[type](values.length);
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    data[index] =
      typeof value === 'number' && (value | 0) === value
        ? value
        : primitiveValue('int', value ?? 0);
  }
  return column(type, shape, data);
}

export function arrowScalarData(
  field: Field,
  values: readonly unknown[],
  shape: ReturnType<typeof validity>,
): Vector | undefined {
  const { type } = field;
  if (type === 'null') {
    return new Vector(type, {
      length: shape.length, nullCount: shape.length, buffers: [], children: [],
    });
  }
  if (type === 'bool') {
    const data = new Uint8Array(Math.ceil(values.length / 8));
    values.forEach((value, i) => {
      if (value === true) {
        setBit(data, i);
      }
    });
    return column(type, shape, data);
  }
  if (type === 'int8' || type === 'int16' || type === 'int32') {
    return integerData(type, values, shape);
  }
  if (type === 'float16') {
    return arrowFloat16Data(type, field.name, values, shape);
  }
  if (type === 'int64') {
    const data = new BigInt64Array(values.length);
    for (let index = 0; index < values.length; index++) {
      data[index] = asLong(values[index] ?? 0n, field.name);
    }
    return column(type, shape, data);
  }
  if (type === 'float32' || type === 'float64') {
    const data = type === 'float32'
      ? new Float32Array(values.length) : new Float64Array(values.length);
    const kind = type === 'float32' ? 'float' : 'double';
    for (let index = 0; index < values.length; index++) {
      const value = values[index];
      data[index] =
        typeof value === 'number' ? value : primitiveValue(kind, value ?? 0);
    }
    return column(type, shape, data);
  }
  if (type === 'date32') {
    return column(type, shape, Int32Array.from(values, (value) =>
      value == null ? 0 : parseDate(value),
    ));
  }
  if (typeof type === 'object' && type.kind === 'time') {
    return column(type, shape, BigInt64Array.from(values, (value) =>
      value == null ? 0n : parseTime(value),
    ));
  }
  if (typeof type === 'object' && type.kind === 'timestamp') {
    const icebergType = requiredValue(
      field.metadata[arrowIcebergType],
      'Iceberg timestamp type metadata for field ' + field.name,
    );
    const data = BigInt64Array.from(values, (value) =>
      value == null ? 0n : parseTimestampForWrite(icebergType, value),
    );
    return column(type, shape, data);
  }
}
