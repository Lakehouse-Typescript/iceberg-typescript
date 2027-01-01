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
  hour,
  identity,
  month,
  partitionBy,
  truncate,
  voidTransform,
  year,
} from './metadata/partitioning/partition-by.js';
export type {
  BuiltInPartitionTransform,
  PartitionDefinition,
} from './metadata/partitioning/partition-by.js';
export { createMetadata } from './metadata/schema/schema-json.js';
export type {
  DeepReadonly,
  Field,
  FormatVersion,
  IcebergType,
  Schema,
  SchemaInput,
  TableMetadata,
  TableStatisticsFile,
  ValidatedTableMetadata,
} from './metadata/index.js';
export type {
  CatalogListOptions,
  CatalogOperationOptions,
  CatalogRegisterTableOptions,
  CatalogUnregisterTableResult,
  ListTablesOptions,
  Namespace,
  TableIdentifier,
}
  from './catalog/types.js';
export type {
  Catalog,
  CatalogCreateTableOptions,
  CatalogScan,
  CatalogScanOptions,
  CatalogView,
  CatalogTable,
  CatalogTransaction,
  CatalogTransactionTable,
  DropTableOptions,
  PartitionSpecUpdateOptions,
  ReadableCatalogTable,
  RegisterableCatalog,
  RegisterableViewCatalog,
  RenamableViewCatalog,
  SupportsNamespaces,
  TableCatalog,
  TableReaderCatalog,
  TableMetadataUpdates,
  TableWrites,
  TransactionalCatalog,
  UnregisterableCatalog,
  ViewCatalog,
} from './catalog/api.js';
export {
  isRegisterableCatalog, isRegisterableViewCatalog, isRenamableViewCatalog,
  isTransactionalCatalog, isUnregisterableCatalog,
} from './catalog/capabilities.js';
export type { FileIO, ScanOptions, WritableFileIO } from './scan/index.js';
export type {
  ScanExecutionMetricsReporter,
  ScanExecutionReport,
  ScanExecutionTermination,
} from './scan/metadata/metrics.js';
export { flushScanMetrics } from './scan/metadata/metrics.js';
export type { FileVersion } from './io/files/file-version.js';
export { IcebergTable } from './table/iceberg-table.js';
export { bindTable } from './table/bind-table.js';
export type { BindableTable, BoundScanOptions, BoundTable, BoundTableReader }
  from './table/bind-table.js';
export { IcebergTableScan, TableScan } from './scan/builder.js';
export {
  IcebergReadLimitError, isIcebergReadLimitError, validateReadLimits,
} from './io/read/limits.js';
export type { ReadLimits } from './io/read/limits.js';
export {
  RestCatalog,
  RestCatalogError,
  RestCommitUnknownError,
} from './catalog/rest/catalog.js';
export type { RestCatalogConnectOptions }
  from './catalog/rest/catalog.js';
export type {
  RestAccessDelegation, RestCatalogOptions, RestCreateTableOptions,
} from './catalog/rest/types.js';
export type {
  RestFileScanTask,
  RestScanPlan,
  RestScanTaskGroup,
  RestScanTaskGroupPlan,
} from './catalog/rest/scan/index.js';
export type { Predicate } from './predicate/index.js';
export {
  Expressions,
  alwaysFalse,
  alwaysTrue,
  and,
  equal,
  greaterThan,
  greaterThanOrEqual,
  inSet,
  isNaN,
  isNull,
  lessThan,
  lessThanOrEqual,
  not,
  notEqual,
  notIn,
  notNaN,
  notNull,
  notStartsWith,
  or,
  startsWith,
} from './predicate/index.js';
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
export {
  geoJSONToWkb,
  wkbToGeoJSON,
} from './geospatial/geojson.js';
export type {
  GeoJSONGeometry,
  GeoJSONPosition,
} from './geospatial/geojson.js';
export { isIcebergError } from './error-definitions.js';
