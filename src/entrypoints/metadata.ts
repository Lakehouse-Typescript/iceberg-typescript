/** @module iceberg-typescript/metadata */

export { IcebergError, getIcebergErrorCode } from '../errors.js';
export type { IcebergErrorCode } from '../errors.js';
export { indexSchema, schemaFor } from '../metadata/schema.js';
export { parseIcebergJson, stringifyIcebergJson } from '../metadata/json.js';
export { parseMetadata } from '../metadata/table-metadata.js';
export { selectSnapshot } from '../metadata/snapshots.js';
export { specsFor } from '../metadata/layout.js';
export { defineSchema, optional, required } from '../metadata/define-schema.js';
export type {
  FieldDefinition,
  FieldOptions,
  SchemaOptions,
  SchemaRow,
  SchemaWithRow,
  TypeDefinition,
} from '../metadata/define-schema.js';
export { bucket, day, partitionBy, truncate }
  from '../metadata/partition-by.js';
export type { PartitionDefinition } from '../metadata/partition-by.js';
export { createMetadata } from '../metadata/schema-json.js';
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
  Schema,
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
  from '../metadata/stats-fields.js';
