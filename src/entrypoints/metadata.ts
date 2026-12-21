/** @module iceberg-typescript/metadata */

export { IcebergError, getIcebergErrorCode } from '../errors.js';
export type { IcebergErrorCode } from '../errors.js';
export { indexSchema, schemaFor } from '../metadata/schema/schema.js';
export { parseIcebergJson, stringifyIcebergJson } from '../metadata/json.js';
export { parseMetadata } from '../metadata/table-metadata.js';
export { selectSnapshot } from '../metadata/snapshot/index.js';
export { specsFor } from '../metadata/partitioning/layout.js';
export {
  defineSchema,
  optional,
  required,
} from '../metadata/schema/define-schema.js';
export type {
  FieldDefinition,
  FieldOptions,
  SchemaOptions,
  SchemaRow,
  SchemaWithRow,
  TypeDefinition,
} from '../metadata/schema/define-schema.js';
export {
  bucket,
  day,
  hour,
  identity,
  month,
  partitionBy,
  truncate,
  voidTransform,
  year,
}
  from '../metadata/partitioning/partition-by.js';
export type {
  BuiltInPartitionTransform,
  PartitionDefinition,
  PartitionFieldUpdate,
} from '../metadata/partitioning/partition-by.js';
export { createMetadata } from '../metadata/schema/schema-json.js';
export type {
  CreateMetadataOptions,
  EncryptedKey,
  Field,
  FormatVersion,
  IcebergType,
  ListType,
  LongLike,
  MapType,
  ParseMetadataOptions,
  PartitionField,
  PartitionFieldInput,
  PartitionSpec,
  PartitionStatisticsFile,
  Primitive,
  VectorElement,
  VectorType,
  Schema,
  SchemaInput,
  Snapshot,
  SnapshotReference,
  SnapshotSelection,
  SortField,
  SortOrder,
  StatisticsBlobMetadata,
  StructType,
  TableMetadata,
  ValidatedTableMetadata,
  TableStatisticsFile,
} from '../metadata/index.js';

export type { StatsOnlyField, StatsOnlyFieldInput }
  from '../metadata/metrics/fields.js';
