import type { FileIO } from '../io/files/file-io.js';
import type { Schema, Snapshot, TableMetadata } from '../metadata/index.js';
import type { Row, RowBatchStream, RowStream } from '../rows/index.js';
import { scanRowBatch } from '../rows/batches.js';
import type { ScanRowsItem } from '../rows/batches.js';
import type {
  ColumnScanOptions,
  RowBatchScanOptions,
  ScanOptions,
  ScanRowLimit,
} from './planning/options.js';
import {
  columnScanOutput,
  rowScanOutput,
} from './output/index.js';
import type { ColumnBatch, ScanOutput } from './output/index.js';
import type { ScanMetadataColumns } from './metadata/columns.js';
import type { FileScanTask, ScanSourceTask } from './planning/index.js';
import { rowsFromTasks } from './tasks/processing.js';
import type { ScanReadRestrictions } from './tasks/processing.js';
import {
  cancellableScan,
  streamScanRowBatches,
  streamScanRows,
} from './row-stream.js';
import { scanResult } from './output/snapshot.js';
import type { ScanResultPlan } from './output/snapshot.js';
import type { ScanTaskPlan } from './tasks/types.js';

export { countRows, countRowsByFile, countScanRows } from './count.js';
export { cancellableScan, streamScanRowBatches, streamScanRows };

export type { FileIO, WritableFileIO } from '../io/files/file-io.js';
export { planFiles, splitScanTasks } from './planning/index.js';
export type {
  FileScanRange,
  FileScanTask,
  ScanTaskContext,
  PlanOptions,
  PlannedFile,
} from './planning/index.js';
export type {
  ArrowStringEncoding,
  ColumnScanOptions,
  CountRowsOptions,
  RowBatchScanOptions,
  ScanOptions,
} from './planning/options.js';
export type { ColumnBatch } from './output/index.js';
// Lower-level reads that tests use through this module.
export {
  positionSchema,
  readPositionDeletes,
  readVector,
} from './deletes.js';

export interface PositionedRow {
  task: FileScanTask;
  position: bigint;
  row: Row;
}

export function scanRows<
  TRow extends object = Row,
  TOutput extends object = TRow,
>(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<TRow> = {},
  tasks?: readonly FileScanTask[],
): RowStream<TOutput> {
  return scanRowsForPlan<TRow, TOutput>(
    io,
    metadata,
    options,
    { tasks },
  );
}

/**
 * Scans a subset of a plan produced internally from the selected snapshot's
 * manifests.
 */
export function scanRowsFromSnapshotTasks<
  TRow extends object = Row,
  TOutput extends object = TRow,
>(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<TRow>,
  tasks: readonly FileScanTask[],
): RowStream<TOutput> {
  return scanRowsForPlan<TRow, TOutput>(
    io,
    metadata,
    options,
    {
      tasks,
      readEqualityManifests: true,
    },
  );
}

function scanRowsForPlan<
  TRow extends object,
  TOutput extends object,
>(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<TRow>,
  plan: ScanResultPlan,
): RowStream<TOutput> {
  return cancellableScan(options, (settings) =>
    streamScanRows<TRow, TOutput>(settings, (output) =>
      scanResult(io, metadata, settings, output, plan),
    ),
  );
}

export function scanRowBatches<
  TRow extends object = Row,
  TOutput extends object = TRow,
>(
  io: FileIO,
  metadata: TableMetadata,
  options: RowBatchScanOptions<TRow> = {},
  tasks?: readonly FileScanTask[],
): RowBatchStream<TOutput> {
  return cancellableScan(
    options,
    (settings) =>
      streamScanRowBatches<TRow, TOutput>(settings, (output) =>
        scanResult(io, metadata, settings, output, { tasks }),
      ),
  );
}

export function scanRowsForWrite(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions,
  {
    tasks,
    map,
    positioned = false,
  }: {
    tasks?: readonly FileScanTask[];
    map?: ScanOutput<Row, FileScanTask>['row'];
    positioned?: boolean;
  } = {},
): AsyncGenerator<ScanRowsItem, void, unknown> {
  return cancellableScan(options, (settings) =>
    scanResult<ScanRowsItem>(
      io,
      metadata,
      settings,
      {
        row: map ?? rowScanOutput.row,
        positioned,
        retainFileUris: true,
        rowBatches: {
          enabled: true,
          rewriteColumns: true,
          ...(map && { map }),
          wrap(batch) {
            return { [scanRowBatch]: batch };
          },
        },
      },
      { tasks, readEqualityManifests: true },
    ),
  );
}

export function scanColumns<TRow extends object = Row>(
  io: FileIO,
  metadata: TableMetadata,
  options: ColumnScanOptions<TRow> = {},
  tasks?: readonly FileScanTask[],
): AsyncGenerator<ColumnBatch, void, unknown> {
  return cancellableScan(
    options,
    async function* (settings) {
      yield* scanResult(
        io,
        metadata,
        settings,
        {
          ...columnScanOutput(
            settings.batchSize, settings.signal, settings.limit,
          ),
          decimalCoefficients:
            settings.decimalRepresentation === 'coefficient',
        },
        { tasks },
      );
    },
  );
}

export async function matchingFileTasks(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions,
  matches: (row: Row) => boolean,
): Promise<FileScanTask[]> {
  const files: FileScanTask[] = [];
  let lastMatch: FileScanTask | undefined;
  const scan = cancellableScan(options, (scoped) =>
    scanResult<never>(
      io,
      metadata,
      scoped,
      {
        row(row, task) {
          if (matches(row) && task !== lastMatch) {
            files.push(task);
            lastMatch = task;
          }
          return undefined;
        },
      },
      { exposeTasks: true },
    ),
  );
  for await (const _ of scan) {
    /* The output collects matching tasks. */
  }
  return files;
}

export function scanRowsWithPosition(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions,
  tasks?: readonly FileScanTask[],
  retainFileUris?: true,
): AsyncGenerator<PositionedRow, void, unknown> {
  const strict: ScanOptions = options.orc
    ? { ...options, orc: { ...options.orc, missingKey: 'error' } }
    : options;
  return scanResult(
    io,
    metadata,
    strict,
    {
      row: (row, task, position) => ({ task, position, row }),
      positioned: true,
      ...(retainFileUris && { retainFileUris }),
    },
    { tasks, readEqualityManifests: true },
  );
}

export function scanPlannedOutput<T>(
  io: FileIO,
  metadata: TableMetadata,
  schema: Schema,
  options: ScanOptions<object>,
  output: ScanOutput<T>,
  plan: (io: FileIO) => Promise<readonly FileScanTask[]>,
  snapshots: Snapshot[],
): AsyncGenerator<T, void, unknown> {
  return rowsFromTasks(io, metadata, options, output, () => ({
    schema,
    plan,
    snapshot: snapshots,
  }));
}

export function scanPlannedRowsWithPosition(
  io: FileIO,
  metadata: TableMetadata,
  schema: Schema,
  options: ScanOptions,
  tasks: readonly FileScanTask[],
  restrictions: ScanReadRestrictions | undefined,
  equalitySnapshots: readonly Snapshot[],
): AsyncGenerator<PositionedRow, void, unknown> {
  return rowsFromTasks(
    io,
    metadata,
    options,
    {
      row: (row, task, position) => ({ row, task, position }),
      positioned: true,
    },
    () => ({ schema, plan: () => tasks, equalitySnapshots }),
    restrictions,
  );
}

export function scanRestRows(
  io: FileIO,
  metadata: TableMetadata,
  schema: Schema,
  options: ScanOptions,
  plan: () => readonly ScanSourceTask[] | Promise<readonly ScanSourceTask[]>,
  restrictions?: ScanReadRestrictions,
  sequenceFor?: (task: ScanSourceTask) => Promise<bigint | undefined>,
): RowStream<Row, void> {
  return scanRestOutput(
    io,
    metadata,
    schema,
    options,
    rowScanOutput,
    plan,
    restrictions,
    sequenceFor,
  );
}

export function scanRestOutput<T>(
  io: FileIO,
  metadata: TableMetadata,
  schema: Schema,
  options: ScanOptions,
  output: ScanOutput<T>,
  plan: (
    io: FileIO,
  ) => ScanTaskPlan<ScanSourceTask> | Promise<ScanTaskPlan<ScanSourceTask>>,
  restrictions?: ScanReadRestrictions,
  sequenceFor?: (task: ScanSourceTask) => Promise<bigint | undefined>,
  context: {
    metadataColumns?: ScanMetadataColumns | undefined;
    equalitySnapshots?: readonly Snapshot[] | undefined;
    rowLimit?: ScanRowLimit | undefined;
  } = {},
): AsyncGenerator<T, void, unknown> {
  const { rowLimit, ...source } = context;
  return rowsFromTasks(
    io,
    metadata,
    options,
    output,
    () => ({ schema, plan, ...source, restResiduals: true }),
    restrictions,
    sequenceFor,
    rowLimit,
  );
}
