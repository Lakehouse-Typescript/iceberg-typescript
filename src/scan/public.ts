import type { FileIO } from '../io/files/file-io.js';
import type { TableMetadata } from '../metadata/index.js';
import type { RowBatchStream, RowStream } from '../rows/index.js';
import type { IncrementalAppendScanOptions } from './changes/incremental.js';
import { scanAppends as incrementalRows } from './changes/appends.js';
import {
  scanColumns as columnBatches,
  scanRowBatches as rowBatches,
  scanRows as rows,
} from './index.js';
import type { ColumnBatch } from './output/index.js';
import type { FileScanTask } from './planning/index.js';
import type {
  ColumnScanOptions, RowBatchScanOptions, ScanOptions,
} from './planning/options.js';

/** Scan rows whose field values are determined by table metadata. */
export function scanRows(
  io: FileIO, metadata: TableMetadata, options: ScanOptions = {},
  tasks?: readonly FileScanTask[],
): RowStream {
  return rows(io, metadata, options, tasks);
}

export function scanRowBatches(
  io: FileIO, metadata: TableMetadata,
  options: RowBatchScanOptions = {},
  tasks?: readonly FileScanTask[],
): RowBatchStream {
  return rowBatches(io, metadata, options, tasks);
}

export function scanColumns(
  io: FileIO, metadata: TableMetadata,
  options: ColumnScanOptions = {},
  tasks?: readonly FileScanTask[],
): AsyncGenerator<ColumnBatch, void, unknown> {
  return columnBatches(io, metadata, options, tasks);
}

export function scanAppends(
  io: FileIO, metadata: TableMetadata,
  options: IncrementalAppendScanOptions = {},
): RowStream {
  return incrementalRows(io, metadata, options);
}
