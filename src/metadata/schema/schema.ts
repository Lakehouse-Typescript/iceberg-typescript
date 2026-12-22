import { rowIdField, sequenceField, timestampField } from './columns.js';
import { IcebergError } from '../../errors.js';
import { fileFields } from '../../values/file-value.js';
import { geospatialType } from '../../geospatial/index.js';
import { isVectorType, sameVectorType, vectorParts } from './vector.js';
import { assertSchemaDepth, assertSchemaNesting } from './depth.js';
import {
  isStoredValueExpression,
  INT_MAX,
  INT_MIN,
  MAX_USER_FIELD_ID,
  array,
  integer,
  object,
  string,
} from './values.js';
import type {
  DeepReadonly, Field, FormatVersion, IcebergType, Primitive, Schema,
  TableMetadata,
} from '../types.js';

const maxDecimalPrecision = 38;

function boolean(value: unknown, label: string): asserts value is boolean {
  if (typeof value !== 'boolean') {
    throw new IcebergError('INVALID_METADATA', `Expected boolean for ${label}`);
  }
}

export function decimalParts(
  type: string,
): [precision: number, scale: number] | undefined {
  const match = /^decimal\(\s*(\d+)\s*,\s*(-?\d+)\s*\)$/.exec(type);
  if (!match) {
    return;
  }
  const precision = Number(match[1]);
  const scale = Number(match[2]);
  if (
    precision < 1 ||
    precision > maxDecimalPrecision ||
    scale > precision ||
    scale < INT_MIN
  ) {
    throw new IcebergError('INVALID_METADATA', `Invalid decimal type ${type}`);
  }
  return [precision, scale || 0];
}

export function decimalMayWiden(type: string): boolean {
  return (decimalParts(type)?.[0] ?? maxDecimalPrecision) < maxDecimalPrecision;
}

export function fixedSize(type: string): number | undefined {
  const match = /^fixed\[\s*(\d+)\s*\]$/.exec(type);
  if (!match) {
    return;
  }
  const size = Number(match[1]);
  if (!Number.isSafeInteger(size) || size <= 0 || size > INT_MAX) {
    throw new IcebergError('INVALID_METADATA', `Invalid fixed type ${type}`);
  }
  return size;
}

export function isIcebergPrimitive(type: string): type is Primitive {
  return (
    Object.hasOwn(icebergPrimitiveNames, type) ||
    Boolean(vectorParts(type) || decimalParts(type) ||
      fixedSize(type) || geospatialType(type))
  );
}

export type LineageFields = [Field, Field] | [Field, Field, Field];

export function lineageFields(
  fields: readonly Field[], version: 4,
): [Field, Field, Field];
export function lineageFields(
  fields: readonly Field[], version?: FormatVersion,
): LineageFields;
export function lineageFields(
  fields: readonly Field[],
  version: FormatVersion = 3,
): LineageFields {
  const names = new Set(fields.map((field) => field.name));
  const available = (name: string): string => {
    while (names.has(name)) {
      name += '_';
    }
    return name;
  };
  const lineage: [Field, Field] = [
    { ...rowIdField, name: available(rowIdField.name) },
    { ...sequenceField, name: available(sequenceField.name) },
  ];
  return version === 4
    ? [...lineage, { ...timestampField, name: available(timestampField.name) }]
    : lineage;
}

export function validateIcebergType(
  value: unknown,
): asserts value is IcebergType {
  checkTypeFields(value, false);
}

export function sameIcebergType(
  left: IcebergType,
  right: IcebergType,
): boolean {
  if (left === right) {
    return true;
  }
  if (typeof left === 'string' && typeof right === 'string') {
    if (left.startsWith('vector')) {
      return sameVectorType(left, right);
    }
    const width = fixedSize(left);
    if (width !== undefined) {
      return width === fixedSize(right);
    }
    const leftDecimal = decimalParts(left);
    const rightDecimal = decimalParts(right);
    return leftDecimal !== undefined && rightDecimal !== undefined &&
      leftDecimal[0] === rightDecimal[0] && leftDecimal[1] === rightDecimal[1];
  }
  if (typeof left === 'string' || typeof right === 'string') {
    return false;
  }
  if (left.type === 'list' && right.type === 'list') {
    return (
      left['element-id'] === right['element-id'] &&
      left['element-required'] === right['element-required'] &&
      sameIcebergType(left.element, right.element)
    );
  }
  if (left.type === 'map' && right.type === 'map') {
    return (
      left['key-id'] === right['key-id'] &&
      left['value-id'] === right['value-id'] &&
      left['value-required'] === right['value-required'] &&
      sameIcebergType(left.key, right.key) &&
      sameIcebergType(left.value, right.value)
    );
  }
  return (
    left.type === 'struct' &&
    right.type === 'struct' &&
    left.fields.length === right.fields.length &&
    left.fields.every((field, index) => {
      const other = right.fields[index];
      return (
        other !== undefined &&
        field.id === other.id &&
        field.name === other.name &&
        field.required === other.required &&
        sameIcebergType(field.type, other.type)
      );
    })
  );
}

export function validateSchema(
  value: unknown,
  lastColumnId?: number,
): asserts value is Schema {
  checkSchema(value, false, undefined, lastColumnId);
}

export function validateViewSchema(value: unknown): asserts value is Schema {
  checkSchema(value, false, undefined, undefined, true);
}

export function indexSchema(
  value: unknown,
  allowReserved = false,
): Map<number, Field> {
  return indexedSchema(value, allowReserved).fields;
}

function cloneField(field: DeepReadonly<Field>): Field {
  return { ...field, type: cloneIcebergType(field.type) };
}

function cloneIcebergType(type: DeepReadonly<IcebergType>): IcebergType {
  if (typeof type === 'string') {
    return type;
  }
  switch (type.type) {
    case 'struct':
      return { ...type, fields: type.fields.map(cloneField) };
    case 'list':
      return { ...type, element: cloneIcebergType(type.element) };
    case 'map':
      return {
        ...type,
        key: cloneIcebergType(type.key),
        value: cloneIcebergType(type.value),
      };
    default:
      throw new IcebergError('INVALID_METADATA', 'Unknown Iceberg schema type');
  }
}

/** Copies a schema into mutable input form while preserving nested types. */
export function cloneSchema(schema: DeepReadonly<Schema>): Schema {
  assertSchemaNesting(schema);
  const copy = structuredClone(schema);
  return {
    type: 'struct',
    'schema-id': copy['schema-id'],
    fields: copy.fields.map(cloneField),
    ...(copy['identifier-field-ids'] !== undefined
      ? { 'identifier-field-ids': Array.from(copy['identifier-field-ids']) }
      : {}),
  };
}

export interface IndexedSchema {
  schema: Schema;
  fields: Map<number, Field>;
}

export function indexedSchema(
  value: unknown,
  allowReserved = false,
  lastColumnId?: number,
): IndexedSchema {
  const entries: [number, Field][] = [];
  checkSchema(value, allowReserved, entries, lastColumnId);
  return { schema: value, fields: new Map(entries) };
}

function checkSchema(
  value: unknown,
  allowReserved: boolean,
  entries?: [number, Field][],
  lastColumnId?: number,
  allowZeroFieldId = false,
): asserts value is Schema {
  const schema = object(value, 'schema');
  if (schema.type !== 'struct') {
    throw new IcebergError('INVALID_METADATA', 'A schema must be a struct');
  }
  const schemaId = integer(schema['schema-id'], 'schema-id');
  if (schemaId < 0 || schemaId > INT_MAX) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Schema ID must be a non-negative int',
    );
  }

  const identifiers = checkTypeFields(
    schema,
    allowReserved,
    entries,
    lastColumnId,
    true,
    allowZeroFieldId,
  );
  const ids = schema['identifier-field-ids'];
  if (ids === undefined) {
    return;
  }
  if (
    !Array.isArray(ids) ||
    (ids.length > 0 &&
      (new Set(ids).size !== ids.length ||
        ids.some(
          (id: unknown) => typeof id !== 'number' || !identifiers.has(id),
        )))
  ) {
    throw new IcebergError('INVALID_METADATA', 'Invalid identifier field IDs');
  }
}

function checkTypeFields(
  value: unknown,
  allowReserved: boolean,
  entries?: [number, Field][],
  lastColumnId?: number,
  collectIdentifiers = false,
  allowZeroFieldId = false,
): Set<number> {
  const fieldIds = new Set<number>();
  const identifiers = new Set<number>();
  let position = 0;
  let depth = 0;

  function visitField(
    value: unknown,
    identifier: boolean,
    names?: Set<string>,
  ): void {
    // Reserve the position before descending so the index stays in schema
    // order.
    assertSchemaDepth(++depth);
    try {
      const index = position++;
      checkField(value, identifier, names);
      if (entries) {
        entries[index] = [value.id, value];
      }
    } finally {
      depth--;
    }
  }

  function checkField(
    value: unknown,
    identifier: boolean,
    names?: Set<string>,
  ): asserts value is Field {
    const field = object(value, 'field');
    const name = string(field.name, 'field name');
    const required = field.required;
    boolean(required, 'field required');
    if (!name || names?.has(name)) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Invalid or duplicate field name ${name}`,
      );
    }
    names?.add(name);

    const id = integer(field.id, 'field ID');
    checkFieldId(
      id, fieldIds, allowReserved, lastColumnId, allowZeroFieldId,
    );
    if (field.doc !== undefined) {
      string(field.doc, 'field documentation');
    }
    const type = field.type;
    if (type === 'unknown') {
      checkUnknownField(field, name, required);
    }
    fieldIds.add(id);
    if (type === 'file') {
      for (const child of fileFields(id)) {
        visitField(child, false);
      }
      return;
    }
    if (
      identifier &&
      required &&
      typeof type === 'string' &&
      !isVectorType(type) &&
      !['unknown', 'float', 'double', 'variant'].includes(type)
    ) {
      identifiers.add(id);
    }
    walkType(type, identifier && required, visitField);
  }

  walkType(value, collectIdentifiers, visitField);
  return identifiers;
}

function checkFieldId(
  id: number,
  fieldIds: ReadonlySet<number>,
  allowReserved: boolean,
  lastColumnId: number | undefined,
  allowZero: boolean,
): void {
  if (
    id < 0 ||
    (!allowZero && id === 0) ||
    id > INT_MAX ||
    (!allowReserved && id > MAX_USER_FIELD_ID) ||
    fieldIds.has(id)
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Invalid or duplicate field ID ${id}`,
    );
  }
  if (lastColumnId !== undefined && id > lastColumnId) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Field ID ${id} exceeds last-column-id ${lastColumnId}`,
    );
  }
}

function checkUnknownField(
  field: Record<string, unknown>,
  name: string,
  required: boolean,
): void {
  const writeDefault = field['write-default'];
  const nullWriteDefault =
    writeDefault == null ||
    (isStoredValueExpression(writeDefault) &&
      writeDefault.type === 'literal' &&
      writeDefault.value === null);
  if (required || field['initial-default'] != null || !nullWriteDefault) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Unknown field ${name} must be optional with null defaults`,
    );
  }
}

function walkType(
  value: unknown,
  identifier: boolean,
  visitField: (
    value: unknown,
    identifier: boolean,
    names?: Set<string>,
  ) => void,
): void {
  if (typeof value === 'string') {
    if (!vectorParts(value) && !isIcebergPrimitive(value)) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown Iceberg type ${value}`,
      );
    }
    return;
  }
  const type = object(value, 'type');
  switch (type.type) {
    case 'struct': {
      const names = new Set<string>();
      for (const field of array(type.fields, 'fields')) {
        visitField(field, identifier, names);
      }
      return;
    }
    case 'list':
      boolean(type['element-required'], 'element-required');
      visitField(
        {
          id: type['element-id'],
          name: 'element',
          type: type.element,
          required: type['element-required'],
        },
        false,
      );
      return;
    case 'map':
      boolean(type['value-required'], 'value-required');
      visitField(
        { id: type['key-id'], name: 'key', type: type.key, required: true },
        false,
      );
      visitField(
        {
          id: type['value-id'],
          name: 'value',
          type: type.value,
          required: type['value-required'],
        },
        false,
      );
      return;
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported Iceberg type ${JSON.stringify(type)}`,
      );
  }
}

export function schemaFor(metadata: TableMetadata, id?: number): Schema;
export function schemaFor(
  metadata: DeepReadonly<TableMetadata>, id?: number,
): DeepReadonly<Schema>;
export function schemaFor(
  metadata: TableMetadata | DeepReadonly<TableMetadata>, id?: number,
): Schema | DeepReadonly<Schema>;
export function schemaFor(
  metadata: TableMetadata | DeepReadonly<TableMetadata>,
  id = metadata['current-schema-id'],
): Schema | DeepReadonly<Schema> {
  const schema =
    metadata.schemas?.find((candidate) => candidate['schema-id'] === id) ??
    (metadata['format-version'] === 1 &&
    (id === undefined || (metadata.schema?.['schema-id'] ?? 0) === id)
      ? metadata.schema
      : undefined);
  if (!schema) {
    throw new IcebergError('INVALID_METADATA', `Missing schema ${id}`);
  }
  return schema['schema-id'] === undefined
    ? { ...schema, 'schema-id': 0 }
    : schema;
}

export const icebergPrimitiveNames = Object.freeze({
  boolean: true,
  int: true,
  long: true,
  float: true,
  double: true,
  date: true,
  time: true,
  timestamp: true,
  timestamptz: true,
  timestamp_ns: true,
  timestamptz_ns: true,
  string: true,
  uuid: true,
  binary: true,
  unknown: true,
  variant: true,
});
