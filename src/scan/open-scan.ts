import type { ScanSourceTask } from './planning.js';
import type { FileIO } from '../io/file-io.js';
import type { Schema, TableMetadata } from '../metadata/index.js';
import type { Predicate } from '../predicate/index.js';
import type { ScanOptions } from './options.js';
import type { ScanOutput, ScanOutputInput } from './output.js';
import {
  scanMetadataColumns,
  resolveScanMetadataColumns,
} from './metadata-columns.js';
import {
  withReadSignal, combineReadSignals, yieldToIO,
} from '../io/file-io.js';
import { withReadBudget } from '../io/read-budget.js';
import { projectedFields } from './projection.js';
import type {
  ScanSource,
  ScanReadRestrictions,
  ScanContext,
} from './task-types.js';
let taskReadPlanner:
  typeof import('./task-read-planner.js').TaskReadPlanner | undefined;

async function loadTaskReadPlanner() {
  const { TaskReadPlanner } = await import('./task-read-planner.js');
  return (taskReadPlanner = TaskReadPlanner);
}

function configureRowBatches<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  tasks: readonly Task[],
  limited: boolean,
): void {
  const { output, signal, restrictions, options, metadataColumns } = scan;
  const rowBatches = output.rowBatches;
  if (rowBatches) {
    // Row batches skip per-row callbacks and require any needed lineage inputs
    // up front.
    rowBatches.enabled =
      (!limited || !output.remainingRows) &&
      (!signal || rowBatches.cancellable === true) &&
      !restrictions &&
      !options.filter &&
      !metadataColumns &&
      tasks.every(
        (task) =>
          !options.lineage ||
          task.file.firstRowId == null ||
          task.dataSequenceNumber !== undefined,
      );
  }
}

function scanReadAhead(
  fileConcurrency: number,
  taskCount: number,
  remaining: () => number,
  options: ScanOptions,
  limitByRows: boolean,
) {
  if (Math.min(fileConcurrency, remaining(), taskCount) <= 1) {
    return;
  }
  const controller = new AbortController();
  return {
    controller,
    signal: combineReadSignals(options.signal, controller.signal) ??
      controller.signal,
    limit: () => Math.min(fileConcurrency, remaining()),
    ...(limitByRows && { remaining }),
    trackDemand: options.readLimits?.readAheadBufferBytes !== undefined,
  };
}

async function readPlanWithOutput<T, Task extends ScanSourceTask>(
  io: FileIO,
  plan: ScanSource<Task>['plan'],
  output: () => Promise<ScanOutput<T, Task>>,
) {
  const controller = new AbortController();
  try {
    const tasks = plan(withReadSignal(io, controller.signal));
    // Let Node flush the metadata request before loading the Arrow writer.
    return await Promise.all([tasks, yieldToIO().then(output)]);
  } catch (error) {
    controller.abort(error);
    throw error;
  }
}

function scanMetadataProjection(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions,
  source: Pick<ScanSource<ScanSourceTask>,
    'schema' | 'metadataColumns' | 'snapshot'>,
) {
  const { schema, snapshot } = source;
  const selected =
    source.metadataColumns ?? scanMetadataColumns(metadata, schema, options);
  if (
    !source.metadataColumns && selected?.partitionProjection?.unfamiliar.size
  ) {
    return resolveScanMetadataColumns(
      io, metadata, schema, options, snapshot, selected,
    );
  }
  return selected;
}

async function bindUserPredicate(
  io: FileIO, metadata: TableMetadata, schema: Schema,
  options: ScanOptions, where: Predicate, localRange: boolean,
) {
  if (localRange) {
    const { bindLocalScanRange } =
      await import('./planning/manifest-pruning.js');
    const bound = bindLocalScanRange(io, metadata, schema, options);
    if (bound) {
      return bound;
    }
  }
  const { bindScanPredicate } = await import('../predicate/index.js');
  return bindScanPredicate(
    schema, where, false, options.caseSensitive, options.functions,
  );
}

export async function openScan<T, Task extends ScanSourceTask>(
  fileIO: FileIO,
  metadata: TableMetadata,
  options: ScanOptions,
  outputInput: ScanOutputInput<T, Task>,
  source: ScanSource<Task>,
  restrictions: ScanReadRestrictions | undefined,
  {
    limited,
    remainingRows,
    fileConcurrency,
    rowGroupConcurrency,
    limitByRows,
    smallFilesAhead,
  }: {
    limited: boolean;
    remainingRows: () => number;
    fileConcurrency: number;
    rowGroupConcurrency: number;
    limitByRows: boolean;
    smallFilesAhead: boolean;
  },
) {
  // Closing a scan that reads ahead across files aborts the reads it no longer
  // needs.
  const { schema, plan } = source;
  fileIO = withReadBudget(fileIO, options.readLimits?.inFlightReadBytes);
  const planningIO = withReadSignal(fileIO, options.signal);
  const selected = scanMetadataProjection(fileIO, metadata, options, source);
  const metadataColumns =
    selected instanceof Promise ? await selected : selected;
  const expanded = metadataColumns?.schema ?? schema;
  const predicate = options.where
    ? await bindUserPredicate(
        fileIO, metadata, expanded, options, options.where,
        source.manifestTasks === true && !metadataColumns,
      )
    : undefined;
  const outputProjection = options.columns
    ? projectedFields(expanded, options.columns, options.caseSensitive)
    : schema.fields;
  const projection = metadataColumns
    ? outputProjection.filter((field) => !metadataColumns.ids.has(field.id))
    : outputProjection;
  const opening = typeof outputInput === 'function'
    ? readPlanWithOutput(planningIO, plan, outputInput)
    : Promise.all([plan(planningIO), outputInput]);
  // Start reading manifests before loading per-file readers on a cold scan.
  const [[tasks, output], TaskReadPlanner] = await Promise.all([
    opening,
    taskReadPlanner ?? yieldToIO().then(loadTaskReadPlanner),
  ]);
  const remaining = output.remainingRows ?? remainingRows;
  const streaming = Symbol.asyncIterator in tasks;
  const materialized = streaming ? [] : tasks;
  const scheduling = scanReadAhead(
    fileConcurrency, streaming ? Infinity : materialized.length,
    remaining, options, limitByRows,
  );
  const readAhead = scheduling && {
    ...scheduling,
    smallFileIO: smallFilesAhead ? fileIO : undefined,
  };
  const signal = readAhead?.signal ?? options.signal;
  const scanIO = readAhead
    ? withReadSignal(fileIO, signal)
    : planningIO;
  signal?.throwIfAborted();
  const scan: ScanContext<T, Task> = {
    fileIO,
    scanIO,
    signal,
    metadata,
    options,
    output,
    schema,
    restrictions,
    predicate,
    projection,
    outputProjection,
    metadataColumns,
    rowGroupConcurrency,
    remaining,
    restResiduals: source.restResiduals === true,
  };
  configureRowBatches(scan, materialized, limited);
  const splitReaders = materialized.some(
    (task) => task.range && task.file.format === 'PARQUET',
  )
    ? (await import('../parquet/read/splits.js')).splitParquetReaders(
        scanIO,
        materialized,
        options.encryption?.allowParquetCtr,
      )
    : undefined;
  const planner = new TaskReadPlanner(
    scan,
    materialized,
    source.manifestTasks === true,
    splitReaders,
    source.equalitySnapshots,
  );
  return { tasks, scan, planner, readAhead };
}
