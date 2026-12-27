import { IcebergError } from '../errors.js';
import { namedField } from '../metadata/schema/fields.js';
import type { ColumnReference } from '../metadata/schema/fields.js';
import type {
  Field,
  IcebergType,
  ListType,
  MapType,
  Schema,
} from '../metadata/index.js';

export function fieldLookup(
  fields: readonly Field[],
  caseSensitive: boolean,
): (name: string) => Field | undefined {
  const key = (name: string) => caseSensitive ? name : name.toLowerCase();
  const index = new Map<string, Field | null>();
  for (const field of fields) {
    const name = key(field.name);
    index.set(name, index.has(name) ? null : field);
  }
  return (name) => {
    const field = index.get(key(name));
    // Resolve duplicate names only when requested, just like direct edits.
    return field === null ? namedField(fields, name, caseSensitive) : field;
  };
}

export function pathParts(
  fields: readonly Field[],
  ref: ColumnReference,
  caseSensitive: boolean,
): readonly string[] {
  if (typeof ref !== 'string') {
    return ref;
  }
  return namedField(fields, ref, caseSensitive) ? [ref] : ref.split('.');
}

export function parentFields(
  type: IcebergType,
  remaining: readonly string[],
  caseSensitive: boolean,
): Field[] | undefined {
  if (typeof type === 'string') {
    return;
  }
  if (type.type === 'struct') {
    if (!remaining.length) {
      return type.fields;
    }
    const name = remaining[0];
    if (name === undefined) {
      return;
    }
    const child = namedField(type.fields, name, caseSensitive);
    if (child) {
      return parentFields(child.type, remaining.slice(1), caseSensitive);
    }
    return;
  }
  if (type.type === 'list') {
    return parentFields(
      type.element,
      sameName(remaining[0], 'element', caseSensitive)
        ? remaining.slice(1)
        : remaining,
      caseSensitive,
    );
  }
  if (sameName(remaining[0], 'key', caseSensitive)) {
    throw new IcebergError('INVALID_OPERATION', 'Cannot edit map keys');
  }
  return parentFields(
    type.value,
    sameName(remaining[0], 'value', caseSensitive)
      ? remaining.slice(1)
      : remaining,
    caseSensitive,
  );
}

function sameName(
  left: string | undefined,
  right: string,
  caseSensitive: boolean,
): boolean {
  if (left === undefined) {
    return false;
  }
  return caseSensitive
    ? left === right
    : left.toLowerCase() === right.toLowerCase();
}

type StructColumn = { field: Field; siblings: Field[] };
type LocatedColumn = StructColumn | ListType | MapType;

function findColumn(
  type: IcebergType,
  path: readonly string[],
  caseSensitive: boolean,
): LocatedColumn | undefined {
  if (!path.length || typeof type === 'string') {
    return;
  }
  const name = path[0];
  if (name === undefined) {
    return;
  }
  if (type.type === 'struct') {
    const field = namedField(type.fields, name, caseSensitive);
    if (field) {
      return path.length === 1
        ? { field, siblings: type.fields }
        : findColumn(field.type, path.slice(1), caseSensitive);
    }
    return;
  }
  if (type.type === 'list') {
    if (sameName(name, 'element', caseSensitive) && path.length === 1) {
      return type;
    }
    return findColumn(
      type.element,
      sameName(name, 'element', caseSensitive) ? path.slice(1) : path,
      caseSensitive,
    );
  }
  if (sameName(name, 'key', caseSensitive)) {
    throw new IcebergError('INVALID_OPERATION', 'Cannot edit map keys');
  }
  if (sameName(name, 'value', caseSensitive) && path.length === 1) {
    return type;
  }
  return findColumn(
    type.value,
    sameName(name, 'value', caseSensitive) ? path.slice(1) : path,
    caseSensitive,
  );
}

export function locateColumn(
  schema: Schema,
  ref: ColumnReference,
  caseSensitive: boolean,
): LocatedColumn {
  const path = pathParts(schema.fields, ref, caseSensitive);
  const found = findColumn(schema, path, caseSensitive);
  if (!found) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown column ${path.join('.')}`,
    );
  }
  return found;
}

export function locate(
  schema: Schema,
  ref: ColumnReference,
  caseSensitive: boolean,
): StructColumn {
  const column = locateColumn(schema, ref, caseSensitive);
  if (!('field' in column)) {
    throw new IcebergError(
      'INVALID_OPERATION', 'This edit requires a named struct field',
    );
  }
  return column;
}

export function checkName(
  fields: readonly Field[],
  name: string,
  caseSensitive: boolean,
  current?: Field,
): void {
  if (
    typeof name !== 'string' ||
    !name ||
    fields.some((field) =>
      field !== current && sameName(field.name, name, caseSensitive),
    )
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid or duplicate column name ${name}`,
    );
  }
}

export function validateCaseInsensitiveNames(fields: readonly Field[]): void {
  const names = new Set<string>();
  for (const field of fields) {
    const normalized = field.name.toLowerCase();
    if (names.has(normalized)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Ambiguous case-insensitive column ${field.name}`,
      );
    }
    names.add(normalized);
    validateCaseInsensitiveTypeNames(field.type);
  }
}

function validateCaseInsensitiveTypeNames(type: IcebergType): void {
  if (typeof type === 'string') {
    return;
  }
  if (type.type === 'struct') {
    validateCaseInsensitiveNames(type.fields);
    return;
  }
  if (type.type === 'list') {
    validateCaseInsensitiveTypeNames(type.element);
    return;
  }
  validateCaseInsensitiveTypeNames(type.key);
  validateCaseInsensitiveTypeNames(type.value);
}
