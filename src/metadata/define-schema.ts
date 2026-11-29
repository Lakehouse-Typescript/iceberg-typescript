import { IcebergError } from '../errors.js';
import { columnPath } from './fields.js';
import type { ColumnReference } from './fields.js';
import { validateSchema } from './schema.js';
import type {
  Field, IcebergType, ListType, MapType, Primitive, Schema,
} from './types.js';

export type TypeDefinition = Primitive
  | { type: 'struct'; fields: readonly FieldDefinition[] }
  | {
      type: 'list';
      element: TypeDefinition;
      elementId?: number;
      elementRequired?: boolean;
    }
  | {
      type: 'map';
      key: TypeDefinition;
      value: TypeDefinition;
      keyId?: number;
      valueId?: number;
      valueRequired?: boolean;
    };

export interface FieldOptions {
  id?: number;
  doc?: string;
  initialDefault?: unknown;
  writeDefault?: unknown;
}

export interface FieldDefinition extends FieldOptions {
  name: string;
  required: boolean;
  type: TypeDefinition;
}

export interface SchemaOptions {
  schemaId?: number;
  identifierFields?: readonly ColumnReference[];
}

export function required(
  name: string, type: TypeDefinition, options: FieldOptions = {},
): FieldDefinition {
  return { ...options, name, type, required: true };
}

export function optional(
  name: string, type: TypeDefinition, options: FieldOptions = {},
): FieldDefinition {
  return { ...options, name, type, required: false };
}

export function defineSchema(
  fields: readonly FieldDefinition[],
  options: SchemaOptions = {},
): Schema {
  const used = new Set<number>();
  const assign: ((id: number) => void)[] = [];

  function reserve(id: number | undefined, set: (id: number) => void): void {
    if (id === undefined) {
      assign.push(set);
    } else {
      used.add(id);
      set(id);
    }
  }

  function buildField(input: FieldDefinition): Field {
    const field: Field = {
      id: 0, name: input.name, required: input.required, type: 'unknown',
      ...(input.doc !== undefined && { doc: input.doc }),
      ...(input.initialDefault !== undefined && {
        'initial-default': structuredClone(input.initialDefault),
      }),
      ...(input.writeDefault !== undefined && {
        'write-default': structuredClone(input.writeDefault),
      }),
    };
    reserve(input.id, (id) => { field.id = id; });
    field.type = buildType(input.type);
    return field;
  }

  function buildType(input: TypeDefinition): IcebergType {
    if (typeof input === 'string') {
      return input;
    }
    switch (input.type) {
      case 'struct':
        return { type: 'struct', fields: input.fields.map(buildField) };
      case 'list': {
        const list: ListType = {
          type: 'list',
          'element-id': 0,
          'element-required': input.elementRequired ?? false,
          element: 'unknown',
        };
        reserve(input.elementId, (id) => { list['element-id'] = id; });
        list.element = buildType(input.element);
        return list;
      }
      case 'map': {
        const map: MapType = {
          type: 'map',
          'key-id': 0,
          'value-id': 0,
          'value-required': input.valueRequired ?? false,
          key: 'unknown',
          value: 'unknown',
        };
        reserve(input.keyId, (id) => { map['key-id'] = id; });
        map.key = buildType(input.key);
        reserve(input.valueId, (id) => { map['value-id'] = id; });
        map.value = buildType(input.value);
        return map;
      }
    }
  }

  const schema: Schema = {
    type: 'struct',
    'schema-id': options.schemaId ?? 0,
    fields: fields.map(buildField),
  };
  let next = 1;
  for (const set of assign) {
    while (used.has(next)) {
      next++;
    }
    set(next++);
  }
  if (options.identifierFields !== undefined) {
    schema['identifier-field-ids'] = options.identifierFields.map((column) => {
      const field = columnPath(schema.fields, column)?.at(-1);
      if (!field) {
        throw new IcebergError(
          'INVALID_ARGUMENT', `Unknown identifier column ${column}`,
        );
      }
      return field.id;
    });
  }
  validateSchema(schema);
  return schema;
}
