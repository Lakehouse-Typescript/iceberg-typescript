import { IcebergError } from '../../errors.js';
import { assertSchemaDepth } from './depth.js';
import { columnPath } from './fields.js';
import type { ColumnReference } from './fields.js';
import { validateSchema } from './schema.js';
import { freezeOwnedSnapshot } from '../snapshot/frozen.js';
import type {
  DeepReadonly, Field, IcebergType, ListType, MapType, Primitive, Schema,
  VectorType,
} from '../types.js';
import type { FunctionReference } from '../../expressions/function.js';
import type { Row } from '../../rows/index.js';
import type { MapValue } from '../../values/map.js';
import type { Variant } from '../../variant/value.js';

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

declare const schemaRow: unique symbol;
declare const schemaFields: unique symbol;
declare class DefinedSchema {
  protected readonly schemaIdentity: void;
}

const definedSchema = Symbol.for('iceberg-typescript.defined-schema');

/** An immutable schema whose row type is inferred by defineSchema. */
export type SchemaWithRow<
  TRow extends object,
  Fields extends readonly FieldDefinition[] = readonly FieldDefinition[],
> =
  DeepReadonly<Schema> & DefinedSchema & {
    readonly [schemaRow]: (row: TRow) => TRow;
    readonly [schemaFields]: Fields;
};

export function assertDefinedSchema(schema: object): void {
  if (!schema || typeof schema !== 'object' ||
    Object.getOwnPropertyDescriptor(schema, definedSchema)?.value !== schema) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Binding requires the original schema returned by defineSchema()',
    );
  }
}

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
                    : Type extends `vector(int64,${number})`
                        | `vector(int64, ${number})` ? bigint[]
                      : Type extends VectorType ? number[] : unknown;

type IcebergValue<Type extends TypeDefinition> =
  // A dynamic definition has no concrete element or map type to recurse into.
  TypeDefinition extends Type ? unknown :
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
export type SchemaRow<TSchema extends DeepReadonly<Schema>> =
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
  options?: SchemaOptions,
): SchemaWithRow<RowFromFields<Fields>, Fields>;
export function defineSchema(
  fields: readonly FieldDefinition[],
  options: SchemaOptions = {},
): DeepReadonly<Schema> {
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

  function buildField(input: FieldDefinition, depth: number): Field {
    assertSchemaDepth(depth);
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
    field.type = buildType(input.type, depth);
    return field;
  }

  function buildType(input: TypeDefinition, depth: number): IcebergType {
    assertSchemaDepth(depth);
    if (typeof input === 'string') {
      return input;
    }
    switch (input.type) {
      case 'struct':
        return {
          type: 'struct',
          fields: input.fields.map((field) => buildField(field, depth + 1)),
        };
      case 'list': {
        const list: ListType = {
          type: 'list',
          'element-id': 0,
          'element-required': input.elementRequired ?? false,
          element: 'unknown',
        };
        reserve(input.elementId, (id) => { list['element-id'] = id; });
        list.element = buildType(input.element, depth + 1);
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
        map.key = buildType(input.key, depth + 1);
        reserve(input.valueId, (id) => { map['value-id'] = id; });
        map.value = buildType(input.value, depth + 1);
        return map;
      }
    }
  }

  const schema: Schema = {
    type: 'struct',
    'schema-id': options.schemaId ?? 0,
    fields: fields.map((field) => buildField(field, 1)),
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
  // Keep identity across package entry points without copying it on spread.
  Object.defineProperty(schema, definedSchema, { value: schema });
  freezeOwnedSnapshot(schema);
  return schema;
}
