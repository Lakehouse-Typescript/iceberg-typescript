import type { Row } from '../rows/index.js';
import { IcebergError } from '../errors.js';
import { projectionPath } from '../metadata/schema/fields.js';
import type { ColumnReference } from '../metadata/schema/fields.js';
import type { Field, IcebergType, Schema } from '../metadata/index.js';
import { isArray, isRecord } from '../metadata/schema/values.js';
import { mapEntries, mapValue } from '../values/map.js';

export function publicValue(type: IcebergType, value: unknown): unknown {
  if (value == null || typeof type === 'string') {
    return value;
  }
  if (type.type === 'list') {
    if (!isArray(value)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid list value in scan projection',
      );
    }
    return typeof type.element === 'string'
      ? value
      : value.map((element) => publicValue(type.element, element));
  }
  if (type.type === 'map') {
    const entries = mapEntries(value);
    if (!entries) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid map value in scan projection',
      );
    }
    if (typeof type.value === 'string') {
      return value;
    }
    return mapValue(Array.from(entries, ([key, entry]) => [
      key, publicValue(type.value, entry),
    ]));
  }
  if (!isRecord(value)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid struct value in scan projection',
    );
  }
  return Object.fromEntries(
    type.fields.map((child) => [
      child.name,
      publicValue(child.type, value[child.name]),
    ]),
  );
}

function selectedType(
  type: IcebergType,
  paths: readonly Field[][],
): IcebergType {
  if (typeof type === 'string' || paths.some((path) => !path.length)) {
    return type;
  }
  if (type.type === 'struct') {
    return { ...type, fields: selectedFields(paths) };
  }
  if (type.type === 'list') {
    return {
      ...type,
      element: selectedType(
        type.element,
        paths.map((path) => path.slice(1)),
      ),
    };
  }
  // Keep complete keys to preserve map entry identity. A key-only selection
  // reads the whole map.
  const values = paths
    .filter((path) => path[0]?.id === type['value-id'])
    .map((path) => path.slice(1));
  return values.length
    ? { ...type, value: selectedType(type.value, values) }
    : type;
}

function selectedFields(paths: readonly Field[][]): Field[] {
  const groups = new Map<number, { field: Field; children: Field[][] }>();
  for (const [field, ...children] of paths) {
    if (!field) {
      continue;
    }
    const group = groups.get(field.id) ?? { field, children: [] };
    group.children.push(children);
    groups.set(field.id, group);
  }
  return [...groups.values()].map(({ field, children }) => {
    const type = selectedType(field.type, children);
    return type === field.type ? field : { ...field, type };
  });
}

export function projectedFields(
  schema: Schema,
  columns?: readonly ColumnReference[],
  caseSensitive = true,
): Field[] {
  if (!columns) {
    return schema.fields;
  }
  return selectedFields(
    columns.map((reference) => {
      const path = projectionPath(schema.fields, reference, caseSensitive);
      if (!path) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Unknown column ${String(reference)}`,
        );
      }
      return path;
    }),
  );
}

export function projectRow(
  row: Row,
  fields: readonly Field[],
): Row {
  return Object.fromEntries(
    fields.map((field) => [
      field.name,
      publicValue(field.type, row[field.name]),
    ]),
  );
}
