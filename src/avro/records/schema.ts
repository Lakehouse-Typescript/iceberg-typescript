import type {
  AvroField,
  AvroNode,
  AvroNonUnionSchema,
  AvroSchema,
} from '../schema/index.js';
import { IcebergError } from '../../errors.js';
import { avroNode } from '../schema/index.js';
import { object } from '../../metadata/schema/values.js';

export function record(name: string, fields: AvroField[]): AvroNode {
  const names = new Set(fields.map((field) => field.name));
  if (names.size !== fields.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Avro field name collision in ${name}`,
    );
  }
  return { type: 'record', name, fields };
}

export function avroField(
  name: string,
  id: number,
  type: AvroNonUnionSchema,
  required = true,
): AvroField {
  return required
    ? { name, 'field-id': id, type }
    : {
        name,
        'field-id': id,
        type: type === 'null' ? type : ['null', type],
        default: null,
      };
}

export function avroName(name: string): string {
  let sanitized = '';
  for (let i = 0; i < name.length; i++) {
    const char = name.charAt(i);
    if (/[a-zA-Z_]/.test(char) || (i > 0 && /[0-9]/.test(char))) {
      sanitized += char;
    } else if (i === 0 && /[0-9]/.test(char)) {
      sanitized += '_' + char;
    } else {
      sanitized += '_x' + char.charCodeAt(0).toString(16).toUpperCase();
    }
  }
  return sanitized;
}

export function avroFieldNames<T extends { name: string }>(
  fields: readonly T[],
  id: (field: T) => number,
): { field: T; name: string }[] {
  const named = fields.map((field) => ({ field, name: avroName(field.name) }));
  const used = new Set<string>();
  const collisions = new Set<string>();
  for (const { name } of named) {
    if (used.has(name)) {
      collisions.add(name);
    }
    used.add(name);
  }
  if (!collisions.size) {
    return named;
  }
  for (const entry of named) {
    if (entry.field.name === entry.name || !collisions.has(entry.name)) {
      continue;
    }
    let name = `${entry.name}_${id(entry.field)}`;
    while (used.has(name)) {
      name += '_';
    }
    used.add(name);
    entry.name = name;
  }
  return named;
}

export function recordFields(schema: AvroSchema): AvroField[] {
  const fields = avroNode(schema).fields;
  if (!fields) {
    throw new IcebergError('CORRUPT_DATA', 'Missing Avro record fields');
  }
  return fields;
}

const recordFieldIndexes = new WeakMap<
  AvroField[],
  ReadonlyMap<number, AvroField>
>();

export function avroRecordFieldIndex(
  schema: AvroSchema,
  idsByName?: ReadonlyMap<string, number>,
): ReadonlyMap<number, AvroField> {
  const fields = recordFields(schema);
  let known = recordFieldIndexes.get(fields);
  if (!known) {
    const ids = new Map<number, AvroField>();
    for (const field of fields) {
      const id = field['field-id'];
      if (id === undefined) {
        continue;
      }
      if (ids.has(id)) {
        throw new IcebergError('CORRUPT_DATA', `Duplicate Avro field ID ${id}`);
      }
      ids.set(id, field);
    }
    recordFieldIndexes.set(fields, (known = ids));
  }
  if (!idsByName || known.size === fields.length) {
    return known;
  }
  const resolved = new Map(known);
  for (const field of fields) {
    const id = field['field-id'] === undefined
      ? idsByName.get(field.name) : undefined;
    if (id === undefined || known.has(id)) {
      continue;
    }
    if (resolved.has(id)) {
      throw new IcebergError(
        'CORRUPT_DATA', `Ambiguous Avro field name for ID ${id}`,
      );
    }
    resolved.set(id, field);
  }
  return resolved;
}

export function avroFieldReader(
  value: unknown,
  fields: ReadonlyMap<number, AvroField>,
): (id: number) => unknown {
  const row = object(value, 'Avro row');
  return (id) => {
    const field = fields.get(id);
    return field === undefined ? undefined : row[field.name];
  };
}
