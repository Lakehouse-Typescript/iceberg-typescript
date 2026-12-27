import type { FunctionReference } from '../../expressions/function.js';
import type { FunctionDataType } from '../../function-metadata/index.js';
import type { ColumnReference } from '../../metadata/schema/fields.js';
import type {
  ContentFileDescriptor,
  Partition,
  PartitionSummary,
} from '../../manifests/index.js';
import type { Field, IcebergType, PartitionSpec, Primitive }
  from '../../metadata/index.js';
import type { BoundingBox } from '../../parquet/types.js';
import type { Row } from '../../rows/index.js';

export type Comparison = 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte';
export type Special = 'is-null' | 'not-null' | 'is-nan' | 'not-nan';
export type Prefix = 'starts-with' | 'not-starts-with';
export type ColumnTerm = { column: ColumnReference; transform?: string };
export type SpatialPredicate = ColumnTerm & {
  op: 'bbox-intersects';
  bounds: BoundingBox;
};

export type LiteralExpression = {
  type: 'literal';
  value: unknown;
  'data-type'?: IcebergType;
};
export type ReferenceExpression =
  | { type: 'reference'; name: ColumnReference }
  | { type: 'reference'; id: number };

export type ValueExpression =
  | ReferenceExpression
  | LiteralExpression
  | {
      type: 'extract';
      source: ValueExpression;
      path: readonly string[];
      'data-type': Primitive;
    }
  | {
      type: 'apply';
      function: FunctionReference;
      arguments: readonly (ValueExpression | Predicate)[];
    };

export type ExpressionPredicate =
  | { op: Comparison | Prefix; left: ValueExpression; right: ValueExpression }
  | {
      op: 'in';
      child: ValueExpression;
      values: readonly LiteralExpression[];
    }
  | { op: Special; child: ValueExpression };

export type Predicate =
  | { op: 'runtime'; evaluate: (row: Readonly<Row>) => boolean }
  | { op: 'and' | 'or'; predicates: Predicate[] }
  | { op: 'not'; predicate: Predicate }
  | (ColumnTerm &
      (
        | { op: Comparison; value: unknown }
        | { op: 'in'; values: readonly unknown[] }
        | { op: Prefix; value: string }
        | { op: Special }
      ))
  | ExpressionPredicate
  | SpatialPredicate;
export type Evaluate<Input> = (input: Input) => boolean;
export type ColumnValues = readonly unknown[];
export type BindColumnPath = (
  path: readonly Field[],
) => ((input: ColumnValues) => unknown) | undefined;
export type PartitionFilter = (
  values: Partition | PartitionSummary[],
) => boolean;
export type PartitionTest =
  | {
      op: Comparison;
      literals: readonly unknown[];
      matchesNull: boolean;
      matchesNaN: boolean;
    }
  | { op: Special };
export type MetricsField = { id: number; nullableParent: boolean };
export interface VariantField {
  id: number;
  path: string;
  members: readonly string[];
}
export type PredicateBloom = (
  fieldId: number,
  type: Primitive,
  value: unknown,
) => boolean;
export type PredicateMetrics = Pick<
  ContentFileDescriptor,
  | 'recordCount'
  | 'valueCounts'
  | 'nullCounts'
  | 'nanCounts'
  | 'lowerBounds'
  | 'upperBounds'
  | 'tightStats'
> & {
  mightContain?: PredicateBloom;
  variantFieldRange?(
    field: VariantField,
    type: Primitive,
  ): ValueRange | undefined;
  statsFieldId?(key: string): number | undefined;
};
export interface IntegerRange {
  id: number;
  lower: number;
  upper: number;
}
export interface IntegerMembership {
  readonly id: number;
  readonly members: Pick<ReadonlySet<number | bigint>, 'has'>;
  readonly negated: boolean;
  readonly points?: readonly [number, number];
}

export interface StringMembership {
  readonly id: number;
  readonly members: ReadonlySet<string>;
  readonly key: string;
}

export interface BoundPredicate {
  fieldIds: ReadonlySet<number>;
  plainComparison?: true;
  integerRange?: IntegerRange;
  conjuncts?: readonly BoundPredicate[];
  integerMembership?: IntegerMembership;
  stringMembership?: StringMembership;
  bloomFields?(negated?: boolean): readonly number[];
  variantFields?: readonly VariantField[];
  // When omitted, every referenced field requires its full value.
  fullFieldIds?: readonly number[];
  evaluate(row: Row): boolean;
  bindColumns?(bindPath: BindColumnPath): Evaluate<ColumnValues> | undefined;
  mightMatch(file: PredicateMetrics, negated?: boolean): boolean;
  allMatch?(file: PredicateMetrics, negated?: boolean): boolean;
  project(
    spec: PartitionSpec,
    changedTypes: ReadonlySet<number>,
    negated?: boolean,
    canProjectAfterPromotion?: (
      field: Field, transform: string, specId: number,
    ) => boolean,
  ): PartitionFilter;
}

export interface BoundValue {
  type: IcebergType;
  fieldIds: ReadonlySet<number>;
  evaluate(row: Row): unknown;
  decimalCoefficient?(row: Row): bigint | null;
  field?: MetricsField;
  variant?: VariantField;
  statsKey?: string | undefined;
}

export interface ExpressionBinding {
  caseSensitive: boolean;
  restResidual: boolean;
  resolveFunction?: WriteDefaultFunctionResolver | undefined;
  builtInAliases?: boolean;
  onFloatPromotion?: (() => void) | undefined;
}

export type WriteDefaultFunctionResolver = (
  reference: FunctionReference,
  argumentTypes: readonly IcebergType[],
) =>
  | {
      type: FunctionDataType;
      evaluate(...args: unknown[]): unknown;
    }
  | undefined;

export type ValueKinds = { nulls: boolean; nans: boolean; ordinary: boolean };
export type ValueRange = ValueKinds & { lower?: unknown; upper?: unknown };

export type CompoundPredicate = Extract<Predicate, { op: 'and' | 'or' }>;
export type ColumnPredicate = Extract<Predicate, ColumnTerm>;
export type PrefixPredicate = Extract<ColumnPredicate, { op: Prefix }>;
export type SpecialPredicate = Extract<ColumnPredicate, { op: Special }>;
export type ComparisonPredicate = Extract<
  ColumnPredicate,
  { op: Comparison | 'in' }
>;
