import type { ScanSourceTask } from './planning/index.js';
import type { FileIO } from '../io/files/file-io.js';
import type { Schema, TableMetadata } from '../metadata/index.js';
import { specsFor } from '../metadata/index.js';
import { isBuiltInLocalRangeRead, isLocalFileIO }
  from '../io/local/file-io.js';
import type { Predicate } from '../predicate/index.js';
import type { ScanOptions } from './planning/options.js';
import type { ScanOutput, ScanOutputInput } from './output/index.js';
import {
  scanMetadataColumns,
  resolveScanMetadataColumns,
} from './metadata/columns.js';
import {
  withReadSignal, combineReadSignals, fileReadSignal, yieldToIO,
} from '../io/files/file-io.js';
import { withReadBudget } from '../io/read/budget.js';
import { smallParquetRangeBytes } from '../io/read/projection.js';
import { projectedFields } from './projection.js';
import { planIdentityRange } from './planning/identity-range.js';
import { openingRemoteManifestList } from './planning/manifest-list-cache.js';
import { sourceTypeChangesForPlan } from './planning/scan-schema.js';
import type {
  ScanSource,
  ScanReadRestrictions,
  ScanContext,
} from './tasks/types.js';
let taskReadPlanner:
  typeof import('./tasks/read-planner.js').TaskReadPlanner | undefined;

function localParquetReadAhead(
  io: FileIO, options: ScanOptions<object>, tasks: readonly ScanSourceTask[],
): number | undefined {
  if (
    tasks.length > 1 && options.fileConcurrency === undefined &&
    options.rowGroupConcurrency === undefined && !options.readLimits &&
    !options.where && !options.filter && !options.dataFileObserver &&
    isBuiltInLocalRangeRead(io) &&
    tasks.every(({ file, deletes, range, residual }) =>
      file.format === 'PARQUET' && file.fileSize >= 12n &&
      file.fileSize <= smallParquetRangeBytes && file.keyMetadata == null &&
      !file.columnFiles?.length && !deletes.length && !file.deletionVector &&
      !range && !residual)
  ) {
    return 4;
  }
}

async function loadTaskReadPlanner() {
  const { TaskReadPlanner } = await import('./tasks/read-planner.js');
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
  options: ScanOptions<object>,
  limitByRows: boolean,
  smallFileConcurrency?: number,
) {
  if (
    Math.min(Math.max(fileConcurrency, smallFileConcurrency ?? 1),
      remaining(), taskCount) <= 1
  ) {
    return;
  }
  const controller = new AbortController();
  return {
    controller,
    signal: combineReadSignals(options.signal, controller.signal) ??
      controller.signal,
    limit: () => Math.min(fileConcurrency, remaining()),
    ...(smallFileConcurrency !== undefined && { smallFileConcurrency }),
    ...(limitByRows && { remaining }),
    trackDemand: options.readLimits?.readAheadBufferBytes !== undefined,
  };
}

function localStreamReadAhead(
  io: FileIO,
  options: ScanOptions<object>,
  nativeColumns: boolean,
  streaming: boolean,
  manifestTasks: boolean,
  limited: boolean,
  restrictions: ScanReadRestrictions | undefined,
): number | undefined {
  if (
    nativeColumns && streaming && manifestTasks && !limited && !restrictions &&
    options.fileConcurrency === undefined &&
    options.rowGroupConcurrency === undefined && !options.readLimits &&
    !options.where && !options.filter && !options.dataFileObserver &&
    isBuiltInLocalRangeRead(io)
  ) {
    return 8;
  }
}

function startFileTasks<Task>(
  tasks: AsyncIterable<Task, void, unknown>, signal: AbortSignal,
): AsyncGenerator<Task, void, unknown> {
  const iterator = tasks[Symbol.asyncIterator]();
  const first = iterator.next();
  void first.catch(() => {});
  let closing: Promise<IteratorResult<Task, void>> | undefined;
  function close() {
    signal.removeEventListener('abort', abort);
    return closing ??= iterator.return?.() ??
      Promise.resolve({ done: true, value: undefined });
  }
  function abort() {
    void close().catch(() => {});
  }
  signal.addEventListener('abort', abort, { once: true });
  if (signal.aborted) {
    abort();
  }
  return (async function* () {
    try {
      for (let item = await first; !item.done; item = await iterator.next()) {
        yield item.value;
      }
    } finally {
      await close();
    }
  })();
}

async function readPlanWithOutput<T, Task extends ScanSourceTask>(
  io: FileIO,
  plan: ScanSource<Task>['plan'],
  output: () => Promise<ScanOutput<T, Task>>,
  loadReaders: () => ReturnType<typeof loadTaskReadPlanner> |
    NonNullable<typeof taskReadPlanner>,
) {
  const controller = new AbortController();
  try {
    const planningIO = withReadSignal(io, controller.signal);
    const tasks = plan(planningIO);
    if (openingRemoteManifestList(io)) {
      const [ready, readers] = await Promise.all([tasks, loadReaders()]);
      const signal = combineReadSignals(fileReadSignal(io), controller.signal)
        ?? controller.signal;
      const primed = Symbol.asyncIterator in ready
        ? startFileTasks(ready, signal) : ready;
      // Start the first data-manifest read before loading the Arrow writer.
      return await Promise.all([primed, yieldToIO().then(output), readers]);
    }
    // Let Node flush the metadata request before loading the Arrow writer.
    return await Promise.all([tasks, yieldToIO().then(output), loadReaders()]);
  } catch (error) {
    controller.abort(error);
    throw error;
  }
}

function scanMetadataProjection(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<object>,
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
  options: ScanOptions<object>, where: Predicate, localRange: boolean,
) {
  if (localRange) {
    const { bindLocalScanRange } =
      await import('./planning/manifest-pruning.js');
    const bound = bindLocalScanRange(io, metadata, schema, options);
    if (bound) {
      return bound;
    }
  }
  const { bindPlanningPredicate } =
    await import('../predicate/expression/binder.js');
  return bindPlanningPredicate(
    schema, where, options.caseSensitive, options.functions,
  );
}

async function planScanInputs<T, Task extends ScanSourceTask>(
  fileIO: FileIO,
  planningIO: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<object>,
  outputInput: ScanOutputInput<T, Task>,
  source: ScanSource<Task>,
  restrictions: ScanReadRestrictions | undefined,
  limited: boolean,
) {
  const { schema, plan } = source;
  const selected = scanMetadataProjection(fileIO, metadata, options, source);
  const metadataColumns =
    selected instanceof Promise ? await selected : selected;
  const expanded = metadataColumns?.schema ?? schema;
  const identity = options.where && !limited && !options.filter &&
    source.manifestTasks && !restrictions && !metadataColumns?.hasPredicate &&
    isLocalFileIO(fileIO)
    ? planIdentityRange(
        metadata, schema, specsFor(metadata), options,
        sourceTypeChangesForPlan(metadata, schema),
      )
    : undefined;
  let predicate = options.where && !identity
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
  // Start reading manifests before loading per-file readers on a cold scan.
  const loadReaders = () => taskReadPlanner ??
    yieldToIO().then(loadTaskReadPlanner);
  const [tasks, output, TaskReadPlanner] = typeof outputInput === 'function'
    ? await readPlanWithOutput(planningIO, plan, outputInput, loadReaders)
    : await Promise.all([plan(planningIO), outputInput, loadReaders()]);
  const streaming = Symbol.asyncIterator in tasks;
  const materialized = streaming ? [] : tasks;
  if (identity && options.where &&
      (streaming || materialized.some((task) => identity.residual(task)))) {
    predicate = await bindUserPredicate(
      fileIO, metadata, expanded, options, options.where, !metadataColumns,
    );
  }
  return {
    metadataColumns, predicate, outputProjection, projection,
    tasks, output, TaskReadPlanner, streaming, materialized,
  };
}

export async function openScan<T, Task extends ScanSourceTask>(
  fileIO: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<object>,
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
  const { schema } = source;
  fileIO = withReadBudget(fileIO, options.readLimits?.inFlightReadBytes);
  const planningIO = withReadSignal(fileIO, options.signal);
  const {
    metadataColumns, predicate, outputProjection, projection,
    tasks, output, TaskReadPlanner, streaming, materialized,
  } = await planScanInputs(
    fileIO, planningIO, metadata, options, outputInput, source,
    restrictions, limited,
  );
  const remaining = output.remainingRows ?? remainingRows;
  const localConcurrency =
    output.nativeColumns && !limited && !restrictions && source.manifestTasks
      ? localParquetReadAhead(fileIO, options, materialized) : undefined;
  const smallFileConcurrency = localStreamReadAhead(
    fileIO, options, output.nativeColumns === true, streaming,
    source.manifestTasks === true, limited, restrictions,
  );
  const scheduling = scanReadAhead(
    localConcurrency ?? fileConcurrency,
    streaming ? Infinity : materialized.length,
    remaining, options, limitByRows, smallFileConcurrency,
  );
  const readAhead = scheduling && {
    ...scheduling,
    smallFileIO: smallFilesAhead || smallFileConcurrency !== undefined
      ? fileIO : undefined,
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
    ? (await import('../parquet/read/file/splits.js')).splitParquetReaders(
        scanIO,
        materialized,
        options.encryption?.allowParquetCtr,
        options.readLimits?.parquetFooterBytes,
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
