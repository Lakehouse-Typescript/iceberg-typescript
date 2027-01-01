/** @module iceberg-typescript/table */

export { parseNameMapping } from '../metadata/name-mapping.js';
export type { NameMappingField } from '../metadata/name-mapping.js';
export { getCachedTableMetadata } from '../table/local/metadata-cache.js';
export { IcebergTable } from '../table/iceberg-table.js';
export { bindTable } from '../table/bind-table.js';
export type { BindableTable, BoundScanOptions, BoundTable, BoundTableReader }
  from '../table/bind-table.js';
export { IcebergTableScan, TableScan } from '../scan/builder.js';
export { LocalTable } from '../table/local-table.js';
export type {
  CreatedLocalTable, CreateLocalTableOptions, LocalTable as LocalTableInstance,
  LocalTableOptions,
} from '../table/local-table.js';
export type { FileIO, WritableFileIO } from '../io/files/file-io.js';
export type {
  CatalogTable,
  PartitionSpecUpdateOptions,
  TableMetadataUpdates,
  TableWrites,
} from '../catalog/api.js';
export type { SchemaRow } from '../metadata/schema/define-schema.js';
export type {
  ReadonlyRow,
  Row,
  RowBatchStream,
  RowStream,
} from '../rows/index.js';
export { validateReadLimits, type ReadLimits } from '../io/read/limits.js';
export type {
  PlanOptions,
  FileScanTask,
  ScanTaskContext,
} from '../scan/planning/index.js';
export type { PlanTasksOptions } from '../scan/planning/task-groups.js';
export type {
  ColumnPartitionObservers,
  ColumnScanOptions,
  CountRowsOptions,
  RowBatchScanOptions,
  ScanOptions,
} from '../scan/planning/options.js';
export type { ColumnBatch } from '../scan/output/index.js';
export type {
  ScanExecutionMetricsReporter,
  ScanExecutionReport,
  ScanExecutionTermination,
} from '../scan/metadata/metrics.js';
export { flushScanMetrics } from '../scan/metadata/metrics.js';
export type {
  AppendOptions,
  ReplacePartitionsOptions,
  Rows,
} from '../write/index.js';

export type {
  AppendFilesOptions,
  DataFileDescriptor,
  DataFiles,
  DescribeDataFileOptions,
  ManifestPaths,
} from '../write/append/index.js';
export type { OverwriteFilesOptions } from '../write/overwrite-files.js';
export type {
  DeleteFileDescriptor,
  DeletionVectorFileDescriptor,
  DeleteFileReference,
  EqualityDeleteFileDescriptor,
  FileDelta,
  PositionDeleteFileDescriptor,
  RowDeltaOptions,
  RewriteFilesOptions,
} from '../write/file-delta/index.js';
export type {
  Namespace,
  CatalogOperationOptions,
  NamespacePropertyResult,
  NamespacePropertyUpdate,
  TableIdentifier,
} from '../catalog/types.js';
export type {
  AddColumnOptions,
  SchemaEdit,
  SchemaUpdate,
} from '../schema-update/index.js';
export {
  describeDataFile,
  planAppendFiles,
  scanMetadata,
} from '../table/operations.js';
export { CommitConflictError, LocalCommitUnknownError }
  from '../commit/errors.js';
export type { LocalTransaction } from '../table/local/transaction.js';
export type {
  DeleteOptions,
  PositionDelete,
  PositionDeleteOptions,
  PredicateDeleteOptions,
  RowDeleteOptions,
} from '../table/local-table.js';
export type { EqualityDeleteOptions } from '../write/delete/equality.js';
export type { CherryPickOptions } from '../table/cherry-pick/index.js';
export type { RowUpdate, UpdateOptions } from '../write/update.js';
export type { MergeAction, MergeOptions, MergeSourceIndex, SourceRow }
  from '../write/merge/index.js';
export type {
  MetadataEntryRow,
  MetadataFileRow,
  MetadataHistoryRow,
  MetadataLogRow,
  MetadataManifestRow,
  MetadataPartitionRow,
  MetadataPositionDeleteRow,
  MetadataReadableColumnMetrics,
  MetadataReadableMetrics,
  MetadataRefRow,
  MetadataScanOptions,
  MetadataSnapshotRow,
  MetadataTableRows,
  MetadataTableType,
} from '../metadata-tables/index.js';
export type {
  PartitionStatisticsFileInput,
} from '../partition-statistics/registration.js';
export type {
  DistinctValueStatisticsOptions,
  ReadTableStatisticsOptions,
  StatisticsBlobInput,
  StatisticsCommitOptions,
  WriteDistinctValueStatisticsOptions,
  WriteTableStatisticsOptions,
} from '../metrics/table-statistics.js';
export type {
  ComputePartitionStatisticsOptions,
  PartitionStatistics,
  PartitionStatisticsScanOptions,
  ReadPartitionStatisticsOptions,
  WritePartitionStatisticsOptions,
} from '../partition-statistics/index.js';
export type { PartitionWriterOptions } from '../partition/writer.js';
export type {
  SnapshotWriteOptions,
  WriteOptions,
  WriteProgress,
  WriteTiming,
  WriteTimingReporter,
  WriteTimingStage,
} from '../write/control.js';
export type { FastForwardBranchOptions } from '../table/snapshot-refs.js';
