import { IcebergError } from '../../errors.js';
import { isRecord } from './values.js';
import type { Field, IcebergType, Schema } from '../types.js';

export type ColumnReference = string | readonly string[];

export function schemaMembers(
  type: IcebergType,
): readonly { id: number; name: string; type: IcebergType }[] {
  if (typeof type === 'string') {
    return [];
  }
  switch (type.type) {
    case 'struct':
      return type.fields;
    case 'list':
      return [{ id: type['element-id'], name: 'element', type: type.element }];
    case 'map':
      return [
        { id: type['key-id'], name: 'key', type: type.key },
        { id: type['value-id'], name: 'value', type: type.value },
      ];
  }
}

export function partitionColumnNames(schema: Schema) {
  const names = new Map<string, number>();
  const aliases = new Map<string, number>();
  const ids = new Set<number>();
  const visit = (
    type: IcebergType, prefix: string, shortPrefix: string,
  ): void => {
    if (typeof type === 'string') {
      return;
    }
    for (const field of schemaMembers(type)) {
      const name = prefix + field.name;
      const alias = shortPrefix + field.name;
      // Java resolves items.code alongside items.element.code.
      const short = typeof field.type !== 'string' &&
        field.type.type === 'struct' &&
        (type.type === 'list' ||
          (type.type === 'map' && field.name === 'value'));
      visit(field.type, name + '.', short ? shortPrefix : alias + '.');
      names.set(name, field.id);
      if (!aliases.has(alias)) {
        aliases.set(alias, field.id);
      }
      ids.add(field.id);
    }
  };
  visit(schema, '', '');
  return { names, aliases, ids };
}

export function namedField(
  fields: readonly Field[],
  name: string,
  caseSensitive: boolean,
): Field | undefined {
  if (caseSensitive) {
    return fields.find((field) => field.name === name);
  }
  const normalized = name.toLowerCase();
  let match: Field | undefined;
  for (const field of fields) {
    if (field.name.toLowerCase() !== normalized) {
      continue;
    }
    if (match) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Ambiguous case-insensitive column ${name}`,
      );
    }
    match = field;
  }
  return match;
}

export function columnPath(
  fields: readonly Field[],
  reference: ColumnReference,
  caseSensitive = true,
): Field[] | undefined {
  return selectPath(fields, reference, caseSensitive, false);
}

/**
 * Iceberg scan projections can select fields within list elements and map
 * entries.
 */
export function projectionPath(
  fields: readonly Field[],
  reference: ColumnReference,
  caseSensitive = true,
): Field[] | undefined {
  return selectPath(fields, reference, caseSensitive, true);
}

function selectPath(
  fields: readonly Field[],
  reference: ColumnReference,
  caseSensitive: boolean,
  collections: boolean,
): Field[] | undefined {
  if (typeof reference === 'string') {
    const exact = namedField(fields, reference, caseSensitive);
    if (exact) {
      return [exact];
    }
    reference = reference.split('.');
  }
  const path: Field[] = [];
  for (const name of reference) {
    const field = namedField(fields, name, caseSensitive);
    if (!field) {
      return;
    }
    path.push(field);
    const type = field.type;
    if (typeof type === 'string') {
      fields = [];
    } else if (type.type === 'struct') {
      fields = type.fields;
    } else if (!collections) {
      fields = [];
    } else if (type.type === 'list') {
      fields = [
        {
          id: type['element-id'],
          name: 'element',
          type: type.element,
          required: type['element-required'],
        },
      ];
    } else {
      fields = [
        { id: type['key-id'], name: 'key', type: type.key, required: true },
        {
          id: type['value-id'],
          name: 'value',
          type: type.value,
          required: type['value-required'],
        },
      ];
    }
  }
  if (path.length) {
    return path;
  }
}

/** Fields with a single value per row, including collections as a whole. */
export function* rowFields(
  fields: readonly Field[],
): Generator<Field, void, unknown> {
  for (const field of fields) {
    yield field;
    if (typeof field.type !== 'string' && field.type.type === 'struct') {
      yield* rowFields(field.type.fields);
    }
  }
}

export function fieldPath(
  fields: readonly Field[],
  id: number,
): Field[] | undefined {
  for (const field of fields) {
    if (field.id === id) {
      return [field];
    }
    if (typeof field.type !== 'string' && field.type.type === 'struct') {
      const path = fieldPath(field.type.fields, id);
      if (path) {
        return [field, ...path];
      }
    }
  }
}

export function includePath(fields: Field[], path: readonly Field[]): Field[] {
  const head = path[0];
  if (!head) {
    return fields;
  }
  const index = fields.findIndex((field) => field.id === head.id);
  const found = fields[index];
  if (found === head) {
    return fields;
  }
  let projected = head;
  if (path.length > 1) {
    const parent = found ?? head;
    if (typeof parent.type === 'string' || parent.type.type !== 'struct') {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid struct field path');
    }
    const children = includePath(
      found ? parent.type.fields : [],
      path.slice(1),
    );
    projected = { ...parent, type: { ...parent.type, fields: children } };
  }
  if (!found && fields.some((field) => field.name === projected.name)) {
    // A historical equality field can share a name with a later column.
    let name = `${projected.name}_${projected.id}`;
    while (fields.some((field) => field.name === name)) {
      name += '_';
    }
    projected = { ...projected, name };
  }
  return found ? fields.with(index, projected) : [...fields, projected];
}

export function nestedValue(row: unknown, path: readonly Field[]): unknown {
  let current: unknown = row;
  for (const field of path) {
    if (!isRecord(current) || !Object.hasOwn(current, field.name)) {
      return null;
    }
    current = current[field.name];
  }
  return current ?? null;
}
