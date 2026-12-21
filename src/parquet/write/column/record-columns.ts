import type { Row } from '../../../rows/index.js';
import { rowTemplate } from '../../../rows/wide-row-factory.js';
import { types } from 'node:util';
import { IcebergError } from '../../../errors.js';
import { fileValue } from '../../../values/file-value.js';
import { mapWriteEntries } from '../../../values/map-write.js';
import { jsonDefault } from '../../../metadata/schema/field-values.js';
import { decimalParts } from '../../../metadata/schema/schema.js';
import { isVectorType, requireVectorParts }
  from '../../../metadata/schema/vector.js';
import { float16Bits, vectorValue } from '../../../values/vector.js';
import { isArray, object } from '../../../metadata/schema/values.js';
import type { Field, IcebergType, Schema, VectorType }
  from '../../../metadata/index.js';
import {
  decimalValue, primitiveValue, uuidBytes,
} from '../../../values/index.js';
import { primitiveValueForWrite } from '../../../values/primitive.js';
import { variantForWrite } from '../../../variant/decode.js';
import {
  directFlatRecordColumns, isDirectFlatField, mergeDirectColumns,
  unpackInt32Columns,
} from './flat-record-writer.js';
import type { DirectColumn } from './flat-record-writer.js';

interface RecordShape {
  names: ReadonlySet<string>;
  order: readonly string[];
  template: Record<string, undefined>;
}
type RecordShapes = WeakMap<Field[], RecordShape>;

function encodeVector(type: VectorType, value: unknown): unknown {
  const vector = vectorValue(type, value);
  if (requireVectorParts(type).element !== 'float16') {
    return vector;
  }
  return vector.map((item) => {
    const bits = float16Bits(Number(item));
    if (bits === undefined) {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid float16 element');
    }
    return Uint8Array.of(bits & 255, bits >> 8);
  });
}

function encodeValue(
  type: IcebergType,
  value: unknown,
  required: boolean,
  label: string,
  shapes: RecordShapes,
): unknown {
  if (value == null) {
    if (required) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Missing required field ${label}`,
      );
    }
    return null;
  }
  if (type === 'int' && typeof value === 'number' && (value | 0) === value) {
    return value | 0;
  }
  if (typeof type === 'string' && isVectorType(type)) {
    return encodeVector(type, value);
  }
  if (typeof type !== 'string') {
    if (type.type === 'struct') {
      return encodeRecord(type.fields, value, shapes);
    }
    if (type.type === 'list' && isArray(value)) {
      const list: unknown[] = [];
      if (type.element === 'int') {
        for (const item of value) {
          list.push(typeof item === 'number' && (item | 0) === item
            ? item | 0
            : encodeValue('int', item, type['element-required'],
                'list element', shapes));
        }
        return list;
      }
      for (const item of value) {
        list.push(encodeValue(
          type.element,
          item,
          type['element-required'],
          'list element',
          shapes,
        ));
      }
      return list;
    }
    if (type.type === 'map') {
      const entries = mapWriteEntries(value, type.key);
      if (!entries) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Expected a Map or key/value pairs for ${label}`,
        );
      }
      const map: { key: unknown; value: unknown }[] = [];
      for (const [key, item] of entries) {
        map.push({
          key: encodeValue(type.key, key, true, 'map key', shapes),
          value: encodeValue(
            type.value,
            item,
            type['value-required'],
            'map value',
            shapes,
          ),
        });
      }
      return map;
    }
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Cannot write ${label} as ${type.type}`,
    );
  }
  if (type === 'uuid') {
    return uuidBytes(value);
  }
  if (type === 'variant') {
    return variantForWrite(value);
  }
  if (type === 'file') {
    return fileValue(value);
  }
  if (type.startsWith('decimal(') && decimalParts(type)) {
    return decimalValue(type, value);
  }
  return primitiveValueForWrite(type, value);
}

function knownRecordKeys(
  row: Row,
  keys: readonly string[],
  names: ReadonlySet<string>,
  order: readonly string[],
): Row {
  if (keys.length === order.length) {
    let index = 0;
    while (index < keys.length && keys[index] === order[index]) {
      index++;
    }
    if (index === keys.length) {
      return row;
    }
  }
  for (const key of keys) {
    if (!names.has(key)) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown field ${key}`);
    }
  }
  return row;
}

function knownRecord(
  value: unknown,
  names: ReadonlySet<string>,
  order: readonly string[],
): Row {
  const row = object(value, 'row');
  return knownRecordKeys(row, Object.keys(row), names, order);
}

function readField(row: Row, field: Field): unknown {
  const { name, type } = field;
  return Object.hasOwn(row, name)
    ? row[name]
    : jsonDefault(type, field['write-default'], 'write-default');
}

function encodeField(
  row: Row,
  field: Field,
  shapes: RecordShapes,
): unknown {
  return encodeValue(
    field.type,
    readField(row, field),
    field.required,
    field.name,
    shapes,
  );
}

function requiredBooleanColumn(
  field: Field,
  input: unknown[],
): { field: Field; data: Uint8Array | unknown[] } {
  const { name } = field;
  const bytes = new Uint8Array(input.length);
  let sparse: unknown[] | undefined;
  for (let index = 0; index < input.length; index++) {
    if (!(index in input)) {
      if (!sparse) {
        sparse = new Array<unknown>(input.length);
        for (let row = 0; row < index; row++) {
          sparse[row] = bytes[row] === 1;
        }
      }
      continue;
    }
    const row = object(input[index], 'row');
    const keys = Object.keys(row);
    const unknown = keys.length === 1 && keys[0] === name
      ? undefined
      : keys.find((key) => key !== name);
    if (unknown !== undefined) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown field ${unknown}`);
    }
    const value = Object.hasOwn(row, name)
      ? row[name]
      : jsonDefault('boolean', field['write-default'], 'write-default');
    if (value == null) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Missing required field ${name}`,
      );
    }
    const flag = primitiveValue('boolean', value);
    if (sparse) {
      sparse[index] = flag;
    } else {
      bytes[index] = Number(flag);
    }
  }
  return { field, data: sparse ?? bytes };
}

function encodeRecord(
  fields: Field[],
  value: unknown,
  shapes: RecordShapes,
): Row {
  let shape = shapes.get(fields);
  if (!shape) {
    const names = fields.map((field) => field.name);
    shape = {
      names: new Set(names),
      order: names,
      template: rowTemplate(names),
    };
    shapes.set(fields, shape);
  }
  const row = knownRecord(value, shape.names, shape.order);
  const record: Row = { ...shape.template };
  for (const field of fields) {
    record[field.name] = encodeField(row, field, shapes);
  }
  return record;
}

type Int32Column = DirectColumn;

function requiredInt32Columns(
  fields: Field[], input: unknown[],
): Int32Column[] {
  const order = fields.map(({ name }) => name);
  const names = new Set(order);
  const columns: Int32Column[] = fields.map((field) => ({
    field, data: new Int32Array(input.length),
  }));
  let packed = true;
  for (let index = 0; index < input.length; index++) {
    if (!(index in input)) {
      if (packed) {
        unpackInt32Columns(columns, input.length, index);
        packed = false;
      }
      continue;
    }
    const row = knownRecord(input[index], names, order);
    for (const { field, data } of columns) {
      const value = readField(row, field);
      if (value == null) {
        throw new IcebergError(
          'INVALID_ARGUMENT', `Missing required field ${field.name}`,
        );
      }
      data[index] = typeof value === 'number' && (value | 0) === value
        ? value | 0 : primitiveValue('int', value);
    }
  }
  return columns;
}

function physicalRecordColumns(
  schema: Schema,
  input: unknown[],
  from: number,
  resume?: { row: Row; keys: string[] },
): { field: Field; data: unknown[] }[] {
  const { fields } = schema;
  const columns = fields.map((field) => ({
    field,
    data: field.type === 'unknown'
      ? null
      : new Array<unknown>(input.length - from),
  }));
  const physical = columns.flatMap(({ field, data }) =>
    data === null ? [] : [{ field, data }],
  );
  if (!physical.length) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Parquet requires at least one physical column. Use Avro or ORC.',
    );
  }
  const order = fields.map(({ name }) => name);
  const names = new Set(order);
  const shapes: RecordShapes = new WeakMap();
  for (let index = from; index < input.length; index++) {
    if (!(index in input)) {
      continue;
    }
    const row = index === from && resume
      ? knownRecordKeys(resume.row, resume.keys, names, order)
      : knownRecord(input[index], names, order);
    for (const { field, data } of columns) {
      if (data !== null) {
        data[index - from] = encodeField(row, field, shapes);
      } else {
        encodeField(row, field, shapes);
      }
    }
  }
  return physical;
}

type FlatScalar = 'string' | 'int' | 'float' | 'double' | 'long' | 'binary';
type ScalarColumn = unknown[] | Int32Array | Float32Array | Float64Array;

function flatScalarColumn(
  field: Field, type: FlatScalar, input: unknown[],
): ScalarColumn {
  const { name, required } = field;
  let result: ScalarColumn = scalarColumnBuffer(type, input.length, required);
  for (let index = 0; index < input.length; index++) {
    if (!(index in input)) {
      if (!Array.isArray(result)) {
        result = Array.from(result.subarray(0, index));
        result.length = input.length;
      }
      continue;
    }
    const row = object(input[index], 'row');
    const keys = Object.keys(row);
    let value: unknown;
    if (keys.length === 1 && keys[0] === name && !types.isProxy(row)) {
      value = row[name];
    } else {
      for (const key of keys) {
        if (key !== name) {
          throw new IcebergError('INVALID_ARGUMENT', `Unknown field ${key}`);
        }
      }
      value = readField(row, field);
    }
    if (value == null) {
      if (required) {
        throw new IcebergError(
          'INVALID_ARGUMENT', `Missing required field ${name}`,
        );
      }
      result[index] = null;
    } else if (type === 'int' &&
      typeof value === 'number' && (value | 0) === value) {
      result[index] = value | 0;
    } else {
      result[index] = primitiveValue(type, value);
    }
  }
  return result;
}

function scalarColumnBuffer(
  type: FlatScalar, count: number, required: boolean,
): ScalarColumn {
  if (required && count >= 512) {
    if (type === 'int') {
      return new Int32Array(count);
    }
    if (type === 'float') {
      return new Float32Array(count);
    }
    if (type === 'double') {
      return new Float64Array(count);
    }
  }
  return new Array<unknown>(count);
}

export function physicalParquetColumns(
  schema: Schema,
  input: unknown[],
): { field: Field; data: ScalarColumn | Uint8Array | Int32Array }[] {
  const first = schema.fields[0];
  if (
    schema.fields.length === 1 && first?.type === 'boolean' && first.required
  ) {
    return [requiredBooleanColumn(first, input)];
  }
  if (schema.fields.length === 1 && first && (
    first.type === 'string' || first.type === 'float' || first.type === 'int' ||
    first.type === 'double' || first.type === 'long' || first.type === 'binary'
  )) {
    return [{ field: first, data: flatScalarColumn(first, first.type, input) }];
  }
  if (
    schema.fields.length > 1 &&
    schema.fields.every(isDirectFlatField)
  ) {
    const prefix = directFlatRecordColumns(schema.fields, input);
    if (prefix) {
      if (prefix.next === input.length) {
        return prefix.columns;
      }
      const suffix = physicalRecordColumns(
        schema, input, prefix.next, prefix.resume,
      );
      return prefix.next === 0
        ? suffix
        : mergeDirectColumns(prefix.columns, suffix, prefix.next, input);
    }
  }
  if (
    input.length >= 512 && first &&
    schema.fields.every(({ type, required }) => type === 'int' && required)
  ) {
    return requiredInt32Columns(schema.fields, input);
  }
  return physicalRecordColumns(schema, input, 0);
}
