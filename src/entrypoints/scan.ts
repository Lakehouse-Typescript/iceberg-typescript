/** @module iceberg-typescript/scan */

export { prepareScan } from '../scan/prepare.js';
export type { ScanPreparationOptions } from '../scan/prepare.js';
export { IcebergTableScan, TableScan } from '../scan/builder.js';

export type { StatsFunctionResolver } from '../derived-file-metrics/index.js';
export type { ScanFunctionResolver } from '../scan/planning/index.js';
export {
  countRows,
  planFiles,
  scanColumns,
  scanRowBatches,
  scanRows,
  splitScanTasks,
} from '../scan/index.js';
export { aggregateRows } from '../scan/aggregates.js';
export type { ScanAggregate, ScanAggregateValue } from '../scan/aggregates.js';
export type {
  ColumnBatch,
  ColumnScanOptions,
  CountRowsOptions,
  FileScanRange,
  FileScanTask,
  ScanTaskContext,
  PlanOptions,
  PlannedFile,
  RowBatchScanOptions,
  ScanOptions,
} from '../scan/index.js';
export { iterateTaskGroups, planTasks } from '../scan/planning/task-groups.js';
export type { PlanTasksOptions } from '../scan/planning/task-groups.js';
export type {
  ScanExecutionMetricsReporter,
  ScanExecutionReport,
  ScanExecutionTermination,
  ScanMetricsReporter,
  ScanPlanReport,
} from '../scan/metadata/metrics.js';
export { flushScanMetrics } from '../scan/metadata/metrics.js';
export { scanAppends } from '../scan/changes/appends.js';
export { scanChanges } from '../scan/changes/changelog.js';
export type { ChangelogEntry, ChangelogScanOptions }
  from '../scan/changes/changelog.js';
export { diffSnapshotFiles } from '../scan/changes/snapshot-diff.js';
export type {
  SnapshotFileDiff,
  SnapshotFileDiffOptions,
} from '../scan/changes/snapshot-diff.js';
export type {
  IncrementalAppendPlanOptions,
  IncrementalAppendScanOptions,
} from '../scan/changes/incremental.js';
export type { ReadLimits } from '../io/read/limits.js';
export type { ReadProjection } from '../io/read/projection.js';
export type { Row, RowBatchStream, RowStream } from '../rows/index.js';
