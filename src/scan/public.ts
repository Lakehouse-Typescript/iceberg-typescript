import type { FileIO } from '../io/files/file-io.js';
import { copyScanOptions } from './copy-options.js';
import {
  aggregateRows as aggregate, type ScanAggregate, type ScanAggregateResults,
} from './aggregates.js';
import type { TableMetadata } from '../metadata/index.js';
import type { RowBatchStream, RowStream } from '../rows/index.js';
import type { IncrementalAppendScanOptions } from './changes/incremental.js';
import { scanAppends as incrementalRows } from './changes/appends.js';
import {
  scanChanges as changes, type ChangelogEntry, type ChangelogScanOptions,
} from './changes/changelog.js';
import type { ScanReadRestrictions } from './tasks/processing.js';
import {
  countRows as count,
  scanColumns as columnBatches,
  scanRowBatches as rowBatches,
  scanRows as rows,
} from './index.js';
import type { ColumnBatch } from './output/index.js';
import type { FileScanTask, PlanOptions } from './planning/index.js';
import { planFiles as files } from './planning/file-plans.js';
import {
  iterateTaskGroups as groups, planTasks as tasks, type PlanTasksOptions,
} from './planning/task-groups.js';
import type {
  ColumnScanOptions, CountRowsOptions, RowBatchScanOptions, ScanOptions,
} from './planning/options.js';

export async function planFiles(
  io: FileIO, metadata: TableMetadata, options: PlanOptions = {},
): Promise<FileScanTask[]> {
  return files(io, metadata, copyScanOptions(options));
}

export async function planTasks(
  io: FileIO, metadata: TableMetadata, options: PlanTasksOptions = {},
): Promise<FileScanTask[][]> {
  return tasks(io, metadata, copyScanOptions(options));
}

export function iterateTaskGroups(
  io: FileIO, metadata: TableMetadata, options: PlanTasksOptions = {},
): AsyncGenerator<FileScanTask[], void, unknown> {
  return groups(io, metadata, copyScanOptions(options));
}

/** Scan rows whose field values are determined by table metadata. */
export function scanRows(
  io: FileIO, metadata: TableMetadata, options: ScanOptions = {},
  tasks?: readonly FileScanTask[],
): RowStream {
  return rows(io, metadata, copyScanOptions(options), tasks);
}

export function scanRowBatches(
  io: FileIO, metadata: TableMetadata,
  options: RowBatchScanOptions = {},
  tasks?: readonly FileScanTask[],
): RowBatchStream {
  return rowBatches(io, metadata, copyScanOptions(options), tasks);
}

export function scanColumns(
  io: FileIO, metadata: TableMetadata,
  options: ColumnScanOptions = {},
  tasks?: readonly FileScanTask[],
): AsyncGenerator<ColumnBatch, void, unknown> {
  return columnBatches(io, metadata, copyScanOptions(options), tasks);
}

export function scanAppends(
  io: FileIO, metadata: TableMetadata,
  options: IncrementalAppendScanOptions = {},
): RowStream {
  return incrementalRows(io, metadata, copyScanOptions(options));
}

export function scanChanges(
  io: FileIO, metadata: TableMetadata,
  options: ChangelogScanOptions = {},
  restrictions?: ScanReadRestrictions,
): AsyncGenerator<ChangelogEntry, void, unknown> {
  return changes(io, metadata, copyScanOptions(options), restrictions);
}

export async function countRows(
  io: FileIO, metadata: TableMetadata, options: CountRowsOptions = {},
): Promise<bigint> {
  return count(io, metadata, copyScanOptions(options));
}

/** Compute exact aggregates in request order over the selected snapshot. */
export async function aggregateRows<
  const Requests extends readonly ScanAggregate[],
>(
  io: FileIO, metadata: TableMetadata, requests: Requests,
  options: CountRowsOptions = {},
): Promise<ScanAggregateResults<Requests>> {
  return aggregate(
    io, metadata, structuredClone(requests), copyScanOptions(options),
  );
}
