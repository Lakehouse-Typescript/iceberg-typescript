import { IcebergError } from '../errors.js';
import { INT_MAX, array, integer, object, string } from './schema/values.js';
import { indexSchema } from './schema/schema.js';
import { schemaMembers } from './schema/fields.js';
import { parseIcebergJson } from './json.js';
import type { IcebergType, Schema } from './index.js';

export const parquetNativeColumns = Symbol('Parquet native columns');
export const defaultNameMappingProperty = 'schema.name-mapping.default';

export interface NameMappingField {
  names: string[];
  'field-id'?: number;
  fields?: NameMappingField[];
}

function readNameMapping(source: string) {
  const ids = new Set<number>();
  const visit = (value: unknown): NameMappingField[] => {
    const aliases = new Set<string>();
    return array(value, 'name mapping').map((item) => {
      const row = object(item, 'name mapping field');
      const names = array(row.names, 'field names').map((name) =>
        string(name, 'field name'),
      );
      for (const name of names) {
        if (aliases.has(name)) {
          throw new IcebergError(
            'INVALID_METADATA',
            `Duplicate name mapping alias ${name}`,
          );
        }
        aliases.add(name);
      }
      const field: NameMappingField = { names };
      if (row['field-id'] != null) {
        const id = integer(row['field-id'], 'mapped field ID');
        if (id <= 0 || id > INT_MAX || ids.has(id)) {
          throw new IcebergError(
            'INVALID_METADATA',
            `Invalid or duplicate mapped field ID ${id}`,
          );
        }
        ids.add(id);
        field['field-id'] = id;
      }
      if (row.fields != null) {
        field.fields = visit(row.fields);
      }
      return field;
    });
  };
  return { fields: visit(parseIcebergJson(source)), ids };
}

export function parseNameMapping(source: string): NameMappingField[] {
  return readNameMapping(source).fields;
}

export function firstMappedField<T>(
  mapping: NameMappingField | undefined,
  find: (name: string) => T | undefined,
): T | undefined {
  for (const name of mapping?.names ?? []) {
    const field = find(name);
    if (field !== undefined) {
      return field;
    }
  }
}

export function updateDefaultNameMapping(
  before: Schema,
  after: Schema,
  source?: string,
): string | undefined {
  if (source === undefined) {
    return;
  }
  let existing: ReturnType<typeof readNameMapping>;
  try {
    existing = readNameMapping(source);
  } catch {
    // An unrelated schema change can proceed while the stored mapping awaits
    // correction.
    return;
  }
  const oldFields = indexSchema(before);

  function visit(
    mapping: NameMappingField[],
    type: IcebergType,
  ): NameMappingField[] {
    const byId = new Map(schemaMembers(type).map((field) => [field.id, field]));
    const aliases = new Set(mapping.flatMap((field) => field.names));
    function claim(names: string[], name: string): string[] {
      // Preserve ownership of existing aliases, including those used by
      // historical fields.
      if (aliases.has(name)) {
        return names;
      }
      aliases.add(name);
      return [...names, name];
    }

    const updated = mapping.map((field) => {
      const id = field['field-id'];
      const current = id === undefined ? undefined : byId.get(id);
      if (!current) {
        return field;
      }
      const names =
        oldFields.get(current.id)?.name !== current.name
          ? claim(field.names, current.name)
          : field.names;
      const previousChildren = field.fields ?? [];
      const fields = visit(previousChildren, current.type);
      if (names === field.names && fields === previousChildren) {
        return field;
      }
      return {
        ...field,
        names,
        ...(fields !== previousChildren && { fields }),
      };
    });
    for (const field of byId.values()) {
      if (oldFields.has(field.id) || existing.ids.has(field.id)) {
        continue;
      }
      const fields = visit([], field.type);
      updated.push({
        'field-id': field.id,
        names: claim([], field.name),
        ...(fields.length > 0 && { fields }),
      });
    }
    return updated.length === mapping.length &&
      updated.every((field, i) => field === mapping[i])
      ? mapping
      : updated;
  }

  const updated = visit(existing.fields, after);
  if (updated !== existing.fields) {
    return JSON.stringify(updated);
  }
}
