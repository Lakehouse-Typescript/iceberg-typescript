import { IcebergError } from '../../errors.js';
import {
  array,
  integer,
  isArray,
  object,
  string,
} from '../../metadata/schema/values.js';

export type AvroNonUnionSchema = string | AvroNode;
export type AvroSchema = AvroNonUnionSchema | AvroNonUnionSchema[];
export interface AvroField {
  name: string;
  type: AvroSchema;
  'field-id'?: number;
  'iceberg-field-name'?: string;
  default?: unknown;
  aliases?: string[];
}
export interface AvroNode {
  type: string;
  name?: string;
  fields?: AvroField[];
  items?: AvroSchema;
  values?: AvroSchema;
  size?: number;
  logicalType?: string;
  [key: string]: unknown;
}

export const avroNamePattern = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

const avroPrimitiveNames = Object.freeze({
  null: true,
  boolean: true,
  int: true,
  long: true,
  float: true,
  double: true,
  bytes: true,
  string: true,
});
export type AvroPrimitive = keyof typeof avroPrimitiveNames;

function checkStrings(value: unknown, label: string): void {
  for (const item of array(value, label)) {
    string(item, label);
  }
}

function checkNamed(value: Record<string, unknown>): void {
  if (value.namespace !== undefined) {
    string(value.namespace, 'Avro namespace');
  }
  if (value.aliases !== undefined) {
    checkStrings(value.aliases, 'Avro aliases');
  }
  if (value.doc !== undefined) {
    string(value.doc, 'Avro documentation');
  }
}

export function validateAvroSchema(
  value: unknown,
): asserts value is AvroSchema {
  checkSchema(value, true);
}

function checkSchema(value: unknown, allowUnion: boolean): void {
  if (typeof value === 'string') {
    return;
  }
  if (isArray(value)) {
    if (!allowUnion) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'An Avro union cannot contain another union',
      );
    }
    for (const branch of value) {
      checkSchema(branch, false);
    }
    return;
  }
  checkAvroNode(object(value, 'Avro schema'));
}

function checkAvroNode(node: Record<string, unknown>): void {
  const type = string(node.type, 'Avro type');
  const record = type === 'record' || type === 'error';
  if (
    !record &&
    !Object.hasOwn(avroPrimitiveNames, type) &&
    type !== 'array' &&
    type !== 'map' &&
    type !== 'fixed' &&
    type !== 'enum'
  ) {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown Avro type ${type}`);
  }
  if (
    record ||
    type === 'fixed' ||
    type === 'enum' ||
    node.name !== undefined
  ) {
    string(node.name, 'Avro type name');
  }
  if (node.logicalType !== undefined) {
    string(node.logicalType, 'Avro logical type');
  }
  checkNamed(node);
  if (record || node.fields !== undefined) {
    for (const item of array(node.fields, 'Avro fields')) {
      checkAvroField(item);
    }
  }
  if (type === 'array' || node.items !== undefined) {
    checkSchema(node.items, true);
  }
  if (type === 'map' || node.values !== undefined) {
    checkSchema(node.values, true);
  }
  if (type === 'fixed' || node.size !== undefined) {
    integer(node.size, 'Avro fixed size');
  }
  if (type === 'enum') {
    checkStrings(node.symbols, 'Avro enum symbols');
    if (node.default !== undefined) {
      string(node.default, 'Avro enum default');
    }
  }
}

function checkAvroField(item: unknown): void {
  const field = object(item, 'Avro field');
  string(field.name, 'Avro field name');
  if (field['field-id'] !== undefined) {
    integer(field['field-id'], 'Avro field ID');
  }
  if (field['iceberg-field-name'] !== undefined) {
    string(field['iceberg-field-name'], 'Iceberg field name');
  }
  if (field.aliases !== undefined) {
    checkStrings(field.aliases, 'Avro field aliases');
  }
  if (field.doc !== undefined) {
    string(field.doc, 'Avro field documentation');
  }
  if (
    field.order !== undefined &&
    field.order !== 'ascending' &&
    field.order !== 'descending' &&
    field.order !== 'ignore'
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid Avro field order');
  }
  checkSchema(field.type, true);
}

function nonNullAvroSchema(schema: AvroSchema): AvroNonUnionSchema {
  return Array.isArray(schema)
    ? (schema.find(
        (branch) =>
          branch !== 'null' &&
          (typeof branch === 'string' || branch.type !== 'null'),
      ) ?? 'null')
    : schema;
}

export function avroNode(schema: AvroSchema): AvroNode {
  const actual = nonNullAvroSchema(schema);
  return typeof actual === 'string' ? { type: actual } : actual;
}

export function avroFullName(name: string, namespace: string): string {
  if (name.startsWith('.')) {
    return name.slice(1);
  } // A leading dot denotes the root namespace.
  return namespace && !name.includes('.') ? namespace + '.' + name : name;
}

export function avroNodeResolver(
  root: AvroSchema,
): (schema: AvroSchema, enclosing?: AvroNode) => AvroNode {
  const names = new Map<string, AvroNode>();
  const scopes = new WeakMap<AvroNode, string>();
  function visit(schema: AvroSchema, namespace: string): void {
    if (Array.isArray(schema)) {
      for (const branch of schema) {
        visit(branch, namespace);
      }
      return;
    }
    if (typeof schema === 'string') {
      return;
    }
    if (
      schema.name &&
      (schema.type === 'record' ||
        schema.type === 'error' ||
        schema.type === 'fixed' ||
        schema.type === 'enum')
    ) {
      const qualified = avroFullName(
        schema.name,
        typeof schema.namespace === 'string' ? schema.namespace : namespace,
      );
      names.set(qualified, schema);
      namespace = qualified.slice(0, Math.max(0, qualified.lastIndexOf('.')));
    }
    if (namespace) {
      scopes.set(schema, namespace);
    }
    for (const field of schema.fields ?? []) {
      visit(field.type, namespace);
    }
    if (schema.items) {
      visit(schema.items, namespace);
    }
    if (schema.values) {
      visit(schema.values, namespace);
    }
  }
  visit(root, '');
  return (schema, enclosing) => {
    const actual = nonNullAvroSchema(schema);
    if (typeof actual !== 'string') {
      return actual;
    }
    const namespace = enclosing ? (scopes.get(enclosing) ?? '') : '';
    return names.get(avroFullName(actual, namespace)) ?? { type: actual };
  };
}

export function branchType(value: AvroNonUnionSchema): string {
  return typeof value === 'string' ? value : value.type;
}
