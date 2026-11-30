import { IcebergError } from '../errors.js';
import { columnPath } from './fields.js';
import type { ColumnReference } from './fields.js';
import { validateSchema } from './schema.js';
import type {
  Field, IcebergType, ListType, MapType, Primitive, Schema,
} from './types.js';
import type { FunctionReference } from '../expressions/function.js';
import type { Row } from '../rows/index.js';
import type { MapValue } from '../values/map.js';
import type { Variant } from '../variant/value.js';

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

type EmptyStructDefault = { readonly [field: string]: never };
type NonFiniteNumber = 'NaN' | 'Infinity' | '-Infinity' | '+Infinity';

type JsonDefaultValue<Type extends TypeDefinition> =
  Type extends 'boolean' ? boolean
    : Type extends 'int' | 'float' | 'double' ? number | NonFiniteNumber
      : Type extends 'long' ? number | bigint
        : Type extends
            | 'date' | 'time' | 'timestamp' | 'timestamptz'
            | 'timestamp_ns' | 'timestamptz_ns' | 'string' | 'uuid'
            | `decimal(${number},${number})`
            | `decimal(${number}, ${number})` ? string
          : Type extends 'binary' | `fixed[${number}]` ? string
            : Type extends
                | 'unknown' | 'variant' | 'file'
                | `geometry${string}` | `geography${string}` ? null
              : Type extends { type: 'struct' } ? EmptyStructDefault
                : Type extends {
                    type: 'list';
                    element: infer Element extends TypeDefinition;
                    elementRequired?: infer Required extends
                      boolean | undefined;
                  } ? (
                      JsonDefaultValue<Element> |
                      (Required extends true ? never : null)
                    )[]
                  : Type extends {
                      type: 'map';
                      key: infer Key extends TypeDefinition;
                      value: infer Value extends TypeDefinition;
                      valueRequired?: infer Required extends
                        boolean | undefined;
                    } ? {
                        keys: JsonDefaultValue<Key>[];
                        values: (
                          JsonDefaultValue<Value> |
                          (Required extends true ? never : null)
                        )[];
                      }
                    : never;

type FieldDefaultValue<
  Type extends TypeDefinition,
  Required extends boolean,
> = Required extends true
  ? Exclude<JsonDefaultValue<Type>, null>
  : JsonDefaultValue<Type> | null;

type WriteDefaultExpression<
  Type extends TypeDefinition,
  Required extends boolean,
> =
  | {
      type: 'literal';
      value: FieldDefaultValue<Type, Required>;
      'data-type'?: IcebergType;
    }
  | {
      type: 'apply';
      function: FunctionReference;
      arguments: readonly unknown[];
    };

export interface FieldOptions<
  Type extends TypeDefinition = TypeDefinition,
  Required extends boolean = boolean,
> {
  id?: number;
  doc?: string;
  initialDefault?: FieldDefaultValue<Type, Required>;
  writeDefault?:
    | FieldDefaultValue<Type, Required>
    | WriteDefaultExpression<Type, Required>;
}

export interface FieldDefinition<
  Name extends string = string,
  Type extends TypeDefinition = TypeDefinition,
  Required extends boolean = boolean,
> extends FieldOptions<Type, Required> {
  name: Name;
  required: Required;
  type: Type;
}

const schemaRow: unique symbol = Symbol('schemaRow');

export type SchemaWithRow<TRow extends object> = Schema & {
  readonly [schemaRow]: (row: TRow) => TRow;
};

type RequiredFields<Fields extends readonly FieldDefinition[]> = Extract<
  Fields[number], { required: true; name: string }
>;

type OptionalFields<Fields extends readonly FieldDefinition[]> = Extract<
  Fields[number], { required: false; name: string }
>;

type FieldValue<
  Fields extends readonly FieldDefinition[],
  Name extends string,
> =
  Extract<Fields[number], { name: Name }> extends {
    type: infer Type extends TypeDefinition;
  } ? IcebergValue<Type> : never;

type RowFromFields<Fields extends readonly FieldDefinition[]> = {
  [Name in RequiredFields<Fields>['name']]: FieldValue<Fields, Name>;
} & {
  [Name in OptionalFields<Fields>['name']]?: FieldValue<Fields, Name> | null;
};

type FileValue = {
  uri: string | null;
  offset: bigint | null;
  size: bigint | null;
  content_type: string | null;
  checksum: string | null;
  inline: Uint8Array | null;
};

type PrimitiveValue<Type extends Primitive> =
  Type extends 'boolean' ? boolean
    : Type extends 'int' | 'date' | 'float' | 'double' ? number
      : Type extends
          | 'long' | 'time' | 'timestamp' | 'timestamptz'
          | 'timestamp_ns' | 'timestamptz_ns' ? bigint
        : Type extends 'string' | 'uuid' ? string
          : Type extends 'binary' | `fixed[${number}]`
              | `geometry${string}` | `geography${string}` ? Uint8Array
            : Type extends `decimal(${number},${number})`
                | `decimal(${number}, ${number})` ? string
              : Type extends 'variant' ? Variant
                : Type extends 'file' ? FileValue
                  : Type extends 'unknown' ? null
                    : unknown;

type IcebergValue<Type extends TypeDefinition> =
  Type extends Primitive ? PrimitiveValue<Type>
    : Type extends {
        type: 'struct';
        fields: infer Fields extends readonly FieldDefinition[];
      } ? RowFromFields<Fields>
      : Type extends {
          type: 'list';
          element: infer Element extends TypeDefinition;
          elementRequired?: infer Required extends boolean;
        } ? (IcebergValue<Element> | (Required extends true ? never : null))[]
        : Type extends {
            type: 'map';
            key: infer Key extends TypeDefinition;
            value: infer Value extends TypeDefinition;
            valueRequired?: infer Required extends boolean;
          } ? MapValue<
              IcebergValue<Key>,
              IcebergValue<Value> | (Required extends true ? never : null)
            >
          : unknown;

/** Infers the row fields and values for a schema returned by `defineSchema`. */
export type SchemaRow<TSchema extends Schema> =
  TSchema extends SchemaWithRow<infer TRow> ? TRow : Row;

export interface SchemaOptions {
  schemaId?: number;
  identifierFields?: readonly ColumnReference[];
}

export function required<
  const Name extends string,
  const Type extends TypeDefinition,
>(
  name: Name,
  type: Type,
  options: FieldOptions<Type, true> = {},
): FieldDefinition<Name, Type, true> {
  return { ...options, name, type, required: true };
}

export function optional<
  const Name extends string,
  const Type extends TypeDefinition,
>(
  name: Name,
  type: Type,
  options: FieldOptions<Type, false> = {},
): FieldDefinition<Name, Type, false> {
  return { ...options, name, type, required: false };
}

export function defineSchema<const Fields extends readonly FieldDefinition[]>(
  fields: Fields,
  options: SchemaOptions = {},
): SchemaWithRow<RowFromFields<Fields>> {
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
  const schemaWithRow: SchemaWithRow<RowFromFields<Fields>> = {
    ...schema,
    [schemaRow]: (row) => row,
  };
  Object.defineProperty(schemaWithRow, schemaRow, { enumerable: false });
  return schemaWithRow;
}
