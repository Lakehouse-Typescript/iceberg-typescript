import type { ColumnReference } from '../metadata/schema/fields.js';
import type { Primitive, VectorType } from '../metadata/types.js';
import type { FieldDefinition, TypeDefinition }
  from '../metadata/schema/define-schema.js';
import type { Predicate, ValueExpression }
  from '../predicate/expression/types.js';

type ChildField<Type extends TypeDefinition, Collections extends boolean> =
  Type extends {
    type: 'struct'; fields: infer Fields extends readonly FieldDefinition[];
  }
    ? Fields[number]
    : Collections extends true
      ? Type extends {
          type: 'list'; element: infer Element extends TypeDefinition;
        }
        ? FieldDefinition<'element', Element>
        : Type extends {
            type: 'map';
            key: infer Key extends TypeDefinition;
            value: infer Value extends TypeDefinition;
          } ? FieldDefinition<'key', Key> | FieldDefinition<'value', Value>
          : never
      : never;

type Prepend<Name extends string, Path> =
  Path extends readonly string[] ? readonly [Name, ...Path] : never;

type FieldPaths<Field, Collections extends boolean, Allowed> =
  Field extends {
    name: infer Name extends string; type: infer Type extends TypeDefinition;
  }
    ? string extends Name ? never
      : ([Type] extends [Allowed] ? readonly [Name] : never) |
        (TypeDefinition extends Type ? never : Prepend<Name, FieldPaths<
          ChildField<Type, Collections>, Collections, Allowed
        >>)
    : never;

type JoinedPath<Path> =
  Path extends readonly [infer Name extends string] ? Name
    : Path extends readonly [
        infer Name extends string, ...infer Rest extends readonly string[],
      ] ? Name extends `${string}.${string}` ? never
        : JoinedSegments<Rest> extends infer Tail extends string
          ? `${Name}.${Tail}`
          : never
      : never;

type JoinedSegments<Path extends readonly string[]> =
  Path extends readonly [
    infer Name extends string, ...infer Rest extends readonly string[],
  ]
    ? Name extends `${string}.${string}` ? never
      : Rest extends readonly [] ? Name : `${Name}.${JoinedSegments<Rest>}`
    : never;

type FieldReference<Paths, Names extends string> =
  Paths extends readonly [string] ? Paths | JoinedPath<Paths>
    : Paths extends readonly string[]
      ? Paths | Exclude<JoinedPath<Paths>, Names> : never;

/** Schema references, optionally including collection paths for projections. */
export type SchemaColumnReference<
  Fields extends readonly FieldDefinition[],
  Collections extends boolean = false,
  Allowed = TypeDefinition,
> = string extends Fields[number]['name'] ? ColumnReference
  : FieldPaths<Fields[number], Collections, Allowed> extends infer Paths
    ? FieldReference<Paths, Fields[number]['name']>
    : never;

type Comparable = Exclude<
  Primitive, 'file' | 'unknown' | 'variant' | VectorType |
    `geometry${string}` | `geography${string}`
>;

/** Counts accept whole fields. Extrema use comparable primitive fields. */
export type SchemaAggregate<Fields extends readonly FieldDefinition[]> =
  | { op: 'count'; column?: SchemaColumnReference<Fields> }
  | { op: 'count-null'; column: SchemaColumnReference<Fields> }
  | {
      op: 'min' | 'max';
      column: SchemaColumnReference<Fields, false, Comparable>;
    };

/** Values produced for explicitly selected Iceberg scan metadata columns. */
export interface ScanMetadataRow {
  _file: string;
  _pos: bigint;
  _deleted: boolean;
  _spec_id: number;
  _partition: Readonly<Record<string, unknown>> | null;
  _row_id: bigint | null;
  _last_updated_sequence_number: bigint | null;
  _last_updated_timestamp: bigint | null;
}

// Partition field names come from the table's partition spec at runtime.
type MetadataReference = keyof ScanMetadataRow | `_partition.${string}` |
  readonly ['_partition', ...string[]];

export type ScanColumnReference<Fields extends readonly FieldDefinition[]> =
  SchemaColumnReference<Fields, true> | MetadataReference;

type ExpressionWithColumns<Expression, Ref extends ColumnReference> =
  Expression extends { type: 'reference'; name: ColumnReference }
    ? Omit<Expression, 'name'> & { name: Ref }
    : Expression extends { type: 'extract'; source: ValueExpression }
      ? Omit<Expression, 'source'> & {
          source: ExpressionWithColumns<ValueExpression, Ref>;
        }
      : Expression extends { type: 'apply'; arguments: readonly unknown[] }
        ? Omit<Expression, 'arguments'> & {
            arguments: readonly (
              ExpressionWithColumns<ValueExpression, Ref> |
              PredicateWithColumns<Predicate, Ref>
            )[];
          }
        : Expression;

type PredicateWithColumns<P, Ref extends ColumnReference> =
  P extends { op: 'and' | 'or'; predicates: Predicate[] }
    ? Omit<P, 'predicates'> & {
        predicates: PredicateWithColumns<Predicate, Ref>[];
      }
    : P extends { op: 'not'; predicate: Predicate }
      ? Omit<P, 'predicate'> & {
          predicate: PredicateWithColumns<Predicate, Ref>;
        }
      : P extends { column: ColumnReference }
        ? Omit<P, 'column'> & { column: Ref }
        : P extends { left: ValueExpression; right: ValueExpression }
          ? Omit<P, 'left' | 'right'> & {
              left: ExpressionWithColumns<ValueExpression, Ref>;
              right: ExpressionWithColumns<ValueExpression, Ref>;
            }
          : P extends { child: ValueExpression }
            ? Omit<P, 'child'> & {
                child: ExpressionWithColumns<ValueExpression, Ref>;
              }
            : P;

/** Predicates resolve named columns through structs in the bound schema. */
export type SchemaPredicate<Fields extends readonly FieldDefinition[]> =
  Predicate & (string extends Fields[number]['name'] ? Predicate
    : PredicateWithColumns<
        Predicate, SchemaColumnReference<Fields> | MetadataReference
      >);
