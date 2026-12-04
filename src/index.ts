/** @module iceberg-typescript */

export { IcebergError, getIcebergErrorCode } from './errors.js';
export type { IcebergErrorCode } from './errors.js';
export type { MapEntry, MapValue } from './values/map.js';
export {
  parseIcebergJson,
  parseMetadata,
  stringifyIcebergJson,
} from './metadata/index.js';
export {
  defineSchema,
  optional,
  required,
} from './metadata/schema/define-schema.js';
export type {
  FieldDefinition, FieldOptions, SchemaOptions, TypeDefinition,
} from './metadata/schema/define-schema.js';
export type {
  SchemaRow,
  SchemaWithRow,
} from './metadata/schema/define-schema.js';
export {
  bucket,
  day,
  partitionBy,
  truncate,
} from './metadata/partitioning/partition-by.js';
export type {
  PartitionDefinition,
} from './metadata/partitioning/partition-by.js';
export { createMetadata } from './metadata/schema/schema-json.js';
export type {
  DeepReadonly,
  Field,
  FormatVersion,
  IcebergType,
  Schema,
  TableMetadata,
} from './metadata/index.js';
export type {
  CatalogListOptions,
  ListTablesOptions,
  Namespace,
  TableIdentifier,
}
  from './catalog/types.js';
export type { FileIO, ScanOptions, WritableFileIO } from './scan/index.js';
export type { FileVersion } from './io/files/file-version.js';
export { IcebergTable } from './table/iceberg-table.js';
export { IcebergTableScan, TableScan } from './scan/builder.js';
export type { ReadLimits } from './io/read/limits.js';
export {
  RestCatalog,
  RestCatalogError,
  RestCommitUnknownError,
} from './catalog/rest/catalog.js';
export type {
  RestAccessDelegation, RestCatalogOptions, RestCreateTableOptions,
} from './catalog/rest/types.js';
export type { Predicate } from './predicate/index.js';
export type {
  ReadonlyRow,
  Row,
  RowBatchStream,
  RowStream,
} from './rows/index.js';
export type { RestTable } from './catalog/rest/table.js';
export { createHttpFileIO } from './io/http/file-io.js';
export type { HttpFileIOOptions } from './io/http/file-io.js';
export { createR2BindingFileIO } from './io/r2/binding-file-io.js';
export type { R2BucketBinding } from './io/r2/binding-file-io.js';
