import type { FormatVersion } from './schema/values.js';
import type { icebergPrimitiveNames } from './schema/schema.js';
import type { Constraint, ConstraintStatuses } from './schema/constraints.js';
import type { StatsOnlyField } from './metrics/fields.js';
import type { externalTableLocation } from './location.js';

export type { FormatVersion } from './schema/values.js';
export type LongLike = bigint | number;

export type DeepReadonly<T> =
  T extends (...args: never[]) => unknown ? T
    : T extends ReadonlyMap<infer K, infer V>
      ? ReadonlyMap<DeepReadonly<K>, DeepReadonly<V>>
      : T extends ReadonlySet<infer V> ? ReadonlySet<DeepReadonly<V>>
        : T extends readonly unknown[]
          ? { readonly [K in keyof T]: DeepReadonly<T[K]> }
          : T extends object
            ? { readonly [K in keyof T]: DeepReadonly<T[K]> }
            : T;

export type Primitive =
  | keyof typeof icebergPrimitiveNames
  | VectorType
  | 'file'
  | 'geometry'
  | 'geography'
  | `geometry(${string})`
  | `geography(${string})`
  | `fixed[${number}]`
  | `decimal(${number},${number})`
  | `decimal(${number}, ${number})`;
export type VectorElement =
  | 'int8' | 'int16' | 'int32' | 'int64' | 'float16' | 'float32' | 'float64';
export type VectorType =
  | `vector(${VectorElement},${number})`
  | `vector(${VectorElement}, ${number})`;
export type IcebergType = Primitive | StructType | ListType | MapType;
export interface Field {
  id: number;
  name: string;
  required: boolean;
  type: IcebergType;
  doc?: string;
  'initial-default'?: unknown;
  'write-default'?: unknown;
}
export interface StructType {
  type: 'struct';
  fields: Field[];
}
export interface ListType {
  type: 'list';
  'element-id': number;
  element: IcebergType;
  'element-required': boolean;
}
export interface MapType {
  type: 'map';
  'key-id': number;
  key: IcebergType;
  'value-id': number;
  value: IcebergType;
  'value-required': boolean;
}
export interface Schema extends StructType {
  'schema-id': number;
  'identifier-field-ids'?: number[];
}

/** A schema accepted by public APIs, including immutable table schemas. */
export type SchemaInput = DeepReadonly<Schema>;

export type TransformSource =
  | { 'source-id': number; 'source-ids'?: never }
  | { 'source-id'?: never; 'source-ids': readonly number[] };

export type PartitionField = TransformSource & {
  'field-id': number;
  name: string;
  transform: string;
};
export type PartitionFieldInput = TransformSource & {
  'field-id'?: number;
  name: string;
  transform: string;
};
export interface PartitionSpec {
  'spec-id': number;
  fields: PartitionField[];
}

export type SortField = TransformSource & {
  transform: string;
  direction: 'asc' | 'desc';
  'null-order': 'nulls-first' | 'nulls-last';
};
export interface SortOrder {
  'order-id': number;
  fields: SortField[];
}
interface SnapshotFields<Long extends LongLike> {
  'snapshot-id': Long;
  'parent-snapshot-id'?: Long;
  'sequence-number'?: Long;
  'timestamp-ms': LongLike;
  summary?: Record<string, string>;
  'schema-id'?: number;
  'first-row-id'?: Long;
  'added-rows'?: Long;
  'key-id'?: string;
  'encrypted-key-metadata'?: string;
  'encrypted-by-id'?: string;
  'constraint-statuses'?: ConstraintStatuses;
}
export type Snapshot<Long extends LongLike = bigint> = SnapshotFields<Long> &
  (
    | {
        'root-manifest': string;
        'root-size-in-bytes': Long;
        'manifest-list'?: never;
        manifests?: never;
      }
    | {
        'root-manifest'?: never;
        'root-size-in-bytes'?: never;
        'manifest-list': string;
        manifests?: never;
      }
    | {
        'root-manifest'?: never;
        'root-size-in-bytes'?: never;
        'manifest-list'?: never;
        manifests: readonly string[];
      }
  );
export interface SnapshotReference<Long extends LongLike = bigint> {
  'snapshot-id': Long;
  type: 'branch' | 'tag';
  'min-snapshots-to-keep'?: number;
  'max-snapshot-age-ms'?: LongLike;
  'max-ref-age-ms'?: LongLike;
}
export interface EncryptedKey {
  'key-id': string;
  'encrypted-key-metadata': string;
  'encrypted-by-id'?: string;
  properties?: Record<string, string>;
}
export interface PartitionStatisticsFile {
  'snapshot-id': bigint;
  'statistics-path': string;
  'file-size-in-bytes': bigint;
}
export interface StatisticsBlobMetadata {
  type: string;
  fields: number[];
  'snapshot-id': bigint;
  'sequence-number': bigint;
  properties?: Record<string, string>;
}
export interface TableStatisticsFile extends PartitionStatisticsFile {
  'file-footer-size-in-bytes': bigint;
  'blob-metadata': StatisticsBlobMetadata[];
  'key-metadata'?: string;
}
interface TableIdentity {
  'format-version': FormatVersion;
  'table-uuid'?: string;
  location: string;
  'last-updated-ms': LongLike;
  properties?: Record<string, string>;
}

interface TableSchemas {
  'last-column-id': number;
  schema?: Schema;
  schemas?: Schema[];
  'current-schema-id'?: number;
}

interface TableLayout {
  'partition-spec'?: PartitionFieldInput[];
  'partition-specs'?: PartitionSpec[];
  'default-spec-id'?: number;
  'last-partition-id'?: number;
  'sort-orders'?: SortOrder[];
  'default-sort-order-id'?: number;
}

interface TableHistory {
  'last-sequence-number'?: bigint;
  'current-snapshot-id'?: bigint | null;
  snapshots?: Snapshot[];
  'snapshot-log'?: { 'timestamp-ms': LongLike; 'snapshot-id': bigint }[];
  'metadata-log'?: { 'timestamp-ms': LongLike; 'metadata-file': string }[];
  refs?: Record<string, SnapshotReference>;
}

interface TableStatistics {
  'partition-statistics'?: PartitionStatisticsFile[];
  /** Optional Puffin registrations, including entries from other writers. */
  statistics?: TableStatisticsFile[];
}

interface TableExtensions {
  'next-row-id'?: bigint;
  'encryption-keys'?: EncryptedKey[];
  'stats-fields'?: StatsOnlyField[];
  constraints?: Constraint[];
  'last-constraint-id'?: number;
}

export interface TableMetadata extends
  TableIdentity, TableSchemas, TableLayout, TableHistory, TableStatistics,
  TableExtensions {
  [externalTableLocation]?: string;
}

interface SequencedTableMetadata extends TableMetadata {
  'table-uuid': string;
  'last-sequence-number': bigint;
  schemas: Schema[];
  'current-schema-id': number;
  'partition-specs': PartitionSpec[];
  'default-spec-id': number;
  'last-partition-id': number;
  'sort-orders': SortOrder[];
  'default-sort-order-id': number;
}

interface RowLineageTableMetadata extends SequencedTableMetadata {
  'next-row-id': bigint;
}

export type ValidatedTableMetadata =
  | (TableMetadata & { 'format-version': 1 })
  | (SequencedTableMetadata & { 'format-version': 2 })
  | (RowLineageTableMetadata & { 'format-version': 3 })
  | (RowLineageTableMetadata & { 'format-version': 4 });
