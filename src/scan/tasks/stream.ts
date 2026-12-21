import type { LineageFields } from '../../metadata/schema/schema.js';
import { hrtime } from 'node:process';
import type { ScanSourceTask } from '../planning/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import { withReadObserver } from '../../io/read/observer.js';
import type { TableMetadata } from '../../metadata/index.js';
import type { ScanOptions } from '../planning/options.js';
import type { ScanOutputInput } from '../output/index.js';
import {
  ScanRowLimit, checkConcurrency, prefersRangeReadAhead,
} from '../planning/options.js';
import { IcebergError } from '../../errors.js';
import { takeBatchRows } from '../../rows/batches.js';
import type { RowBatch } from '../../rows/batches.js';
import type {
  ScanContext,
  ScanReadRestrictions,
  ScanSource,
  TaskRead,
} from './types.js';
import { openScan } from '../open-scan.js';
import { preparedTasks } from './prepared.js';
import { TaskRows } from './rows.js';
import type { PositionDeleteStream } from '../delete-files/position-stream.js';
import { bytesPerMebibyte } from '../../units/bytes.js';
import { reportScanExecution } from '../metadata/metrics.js';
import type {
  ScanExecutionMetricsReporter,
  ScanExecutionTermination,
} from '../metadata/metrics.js';

const remoteFilesInFlight = 8;
const remoteReadAheadBytes = 8 * bytesPerMebibyte;
let positionStreams:
  typeof import('../delete-files/position-stream.js') | undefined;

function scanScheduling(
  remote: boolean, options: ScanOptions<object>, limited: boolean,
  restricted: boolean,
) {
  const smallFilesAhead = remote && !limited && !restricted &&
    options.fileConcurrency === undefined && options.readLimits === undefined;
  const limitByRows =
    remote && limited && !restricted && !options.where && !options.filter &&
    options.fileConcurrency === undefined;
  const fileConcurrency = checkConcurrency(
    'fileConcurrency',
    options.fileConcurrency ??
      (remote && (!limited || limitByRows) ? remoteFilesInFlight : undefined),
  );
  const rowGroupConcurrency = checkConcurrency(
    'rowGroupConcurrency',
    options.rowGroupConcurrency,
  );
  if (
    remote && fileConcurrency > 1 &&
    options.readLimits?.readAheadBufferBytes === undefined
  ) {
    options = {
      ...options,
      readLimits: {
        ...options.readLimits,
        readAheadBufferBytes: remoteReadAheadBytes,
      },
    };
  }
  return {
    options, fileConcurrency, rowGroupConcurrency, limitByRows, smallFilesAhead,
  };
}

async function* emitBatchRows<T, Task extends ScanSourceTask>(
  batch: RowBatch,
  task: Task,
  rows: TaskRows<T, Task>,
  { signal, output, remaining }: ScanContext<T, Task>,
  rowLimit: ScanRowLimit | undefined,
): AsyncGenerator<T, boolean, unknown> {
  for (const row of batch) {
    signal?.throwIfAborted();
    const visible = rows.accept(row);
    if (visible === undefined) {
      continue;
    }
    if (rows.needsDataSequence(row)) {
      await rows.loadDataSequence();
    }
    const result = rows.finishRow(row, visible);
    if (result === undefined) {
      continue;
    }
    const value = output.row(result, task, rows.rowPosition);
    if (value !== undefined) {
      yield value;
      if (rowLimit) {
        if (!output.remainingRows) {
          rowLimit.consume(1);
        }
        if (remaining() === 0) {
          return true;
        }
      }
    }
  }
  return false;
}

function loadStreamedDeletes(
  streams: readonly PositionDeleteStream[],
  position: bigint,
  batch: RowBatch,
) {
  const count = batch.matchingRowCount ?? batch.rowCount;
  if (count === undefined) {
    throw new IcebergError(
      'INTERNAL_ERROR', 'Position deletes require a batch row count',
    );
  }
  if (positionStreams) {
    return positionStreams.streamedDeleteMask(streams, position, count);
  }
  return import('../delete-files/position-stream.js').then((reader) =>
    (positionStreams = reader).streamedDeleteMask(streams, position, count),
  );
}

function readsWholeParquetTask<T, Task extends ScanSourceTask>(
  read: TaskRead<T, Task>,
): boolean {
  return read.task.file.format === 'PARQUET' && !read.task.range;
}

function hasNoTaskFilters<T, Task extends ScanSourceTask>(
  read: TaskRead<T, Task>,
  lineage: LineageFields | undefined,
): boolean {
  const { deletes, selection } = read;
  return !selection && !read.predicate && !read.residual &&
    !read.readLineage && !read.trackPositions && !lineage &&
    !deletes.positionDeletes.length &&
    !deletes.streamedPositionDeletes.length &&
    !deletes.equalityDeletes.length && !deletes.deleteMask;
}

function hasNoScanConstraints<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  rowLimit: ScanRowLimit | undefined,
  sequenceFor: ((task: Task) => Promise<bigint | undefined>) | undefined,
): boolean {
  return !scan.restrictions && !scan.metadataColumns &&
    !scan.options.where && !scan.options.filter &&
    scan.options.limit === undefined && rowLimit === undefined &&
    !sequenceFor;
}

function hasNativeParquetOutput<T, Task extends ScanSourceTask>(
  read: TaskRead<T, Task>,
  scan: ScanContext<T, Task>,
  lineage: LineageFields | undefined,
  sequenceFor: ((task: Task) => Promise<bigint | undefined>) | undefined,
  rowLimit: ScanRowLimit | undefined,
): boolean {
  const { columnOutput } = read;
  const { output } = scan;
  return columnOutput !== undefined && output.nativeColumns === true &&
    readsWholeParquetTask(read) && hasNoTaskFilters(read, lineage) &&
    hasNoScanConstraints(scan, rowLimit, sequenceFor) &&
    !output.positioned && !output.countFile &&
    !output.rowBatches?.enabled && !output.remainingRows;
}

async function* emitNativeParquetBatches<T, Task extends ScanSourceTask>(
  read: TaskRead<T, Task>,
  signal: AbortSignal | undefined,
): AsyncGenerator<T, boolean, unknown> {
  const columnOutput = read.columnOutput;
  if (!columnOutput) {
    return false;
  }
  let decodedRows = 0;
  for await (const batch of read.batches) {
    signal?.throwIfAborted();
    const columns = batch.readColumns?.(true);
    if (!columns) {
      throw new IcebergError(
        'INTERNAL_ERROR', 'Native Parquet scan did not return columns',
      );
    }
    for (const value of columnOutput(columns)) {
      yield value;
    }
    columns.finish?.();
    decodedRows += columns.rowCount;
  }
  if (read.position.row + BigInt(decodedRows) !== read.task.file.recordCount) {
    throw new IcebergError(
      'CORRUPT_DATA', `Unexpected row count in ${read.task.file.path}`,
    );
  }
  return false;
}

async function* emitTaskBatches<T, Task extends ScanSourceTask>(
  read: TaskRead<T, Task>,
  scan: ScanContext<T, Task>,
  lineage: LineageFields | undefined,
  sequenceFor: ((task: Task) => Promise<bigint | undefined>) | undefined,
  rowLimit: ScanRowLimit | undefined,
): AsyncGenerator<T, boolean, unknown> {
  const { signal, output, remaining } = scan;
  if (hasNativeParquetOutput(read, scan, lineage, sequenceFor, rowLimit)) {
    return yield* emitNativeParquetBatches(read, signal);
  }
  const {
    columnOutput, selection, deletes,
  } = read;
  const rowBatches = output.rowBatches;
  const rows = new TaskRows(read, scan, lineage, sequenceFor);
  const { streamedPositionDeletes } = deletes;
  for await (const batch of read.batches) {
    signal?.throwIfAborted();

    const streamed = streamedPositionDeletes.length
      ? await loadStreamedDeletes(
          streamedPositionDeletes, read.position.row, batch,
        )
      : undefined;
    const exclusions = rows.startBatch(streamed);
    // The reader can report a matching row count without decoding the rows.
    if (batch.matchingRowCount !== undefined) {
      rows.countMatching(batch.matchingRowCount, exclusions);
      continue;
    }

    const native =
      output.nativeColumns === true &&
      !selection &&
      (!exclusions || read.task.file.format === 'PARQUET');
    const columns = columnOutput && batch.readColumns?.(native);
    if (columnOutput && columns) {
      for (const value of columnOutput(columns, exclusions, selection)) {
        yield value;
      }
      if (remaining() === 0) {
        return true;
      }
      columns.finish?.();
      rows.skip(columns.rowCount);
      continue;
    }

    // A row batch. Selection and lineage run when the consumer reads its
    // rows.
    const batchRows = rowBatches?.enabled ? batch.rowCount : undefined;
    if (rowBatches && batchRows !== undefined) {
      const visible = rows.selectBatch(
        batch,
        batchRows,
        exclusions,
        rowBatches,
      );
      if (visible) {
        yield rowBatches.wrap(
          rowLimit ? takeBatchRows(visible, rowLimit) : visible,
        );
        if (rowLimit?.remaining === 0) {
          return true;
        }
      }
      continue;
    }

    if (yield* emitBatchRows(batch, read.task, rows, scan, rowLimit)) {
      return true;
    }
  }
  rows.checkRowCount();
  return false;
}

export function rowsFromTasks<T, Task extends ScanSourceTask>(
  fileIO: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<object>,
  outputInput: ScanOutputInput<T, Task>,
  prepare: () => ScanSource<Task> | undefined | Promise<undefined>,
  restrictions?: ScanReadRestrictions,
  sequenceFor?: (task: Task) => Promise<bigint | undefined>,
  rowLimit = options.limit === undefined
    ? undefined : new ScanRowLimit(options.limit),
): AsyncGenerator<T, void, unknown> {
  const reporter = options.executionMetricsReporter;
  if (!reporter) {
    return scanRowsFromTasks(
      fileIO,
      metadata,
      options,
      outputInput,
      prepare,
      restrictions,
      sequenceFor,
      rowLimit,
    );
  }
  return scanRowsWithMetrics(
    fileIO,
    metadata,
    options,
    outputInput,
    prepare,
    restrictions,
    sequenceFor,
    rowLimit,
    reporter,
  );
}

async function* scanRowsWithMetrics<T, Task extends ScanSourceTask>(
  fileIO: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<object>,
  outputInput: ScanOutputInput<T, Task>,
  prepare: () => ScanSource<Task> | undefined | Promise<undefined>,
  restrictions: ScanReadRestrictions | undefined,
  sequenceFor: ((task: Task) => Promise<bigint | undefined>) | undefined,
  rowLimit: ScanRowLimit | undefined,
  reporter: ScanExecutionMetricsReporter,
): AsyncGenerator<T, void, unknown> {
  const started = hrtime.bigint();
  let storageReadBytes = 0n;
  let dataFileTasksStarted = 0;
  let termination: ScanExecutionTermination = 'consumer-stopped';
  const observedOptions: ScanOptions<object> = {
    ...options,
    readObserver(path, bytes) {
      storageReadBytes += BigInt(bytes);
      options.readObserver?.(path, bytes);
    },
    dataFileObserver(path) {
      options.dataFileObserver?.(path);
      dataFileTasksStarted++;
    },
  };
  try {
    yield* scanRowsFromTasks(
      fileIO,
      metadata,
      observedOptions,
      outputInput,
      prepare,
      restrictions,
      sequenceFor,
      rowLimit,
    );
    termination = 'completed';
  } catch (error) {
    termination = options.signal?.aborted ? 'cancelled' : 'failed';
    throw error;
  } finally {
    reportScanExecution(reporter, {
      elapsedNs: hrtime.bigint() - started,
      storageReadBytes,
      dataFileTasksStarted,
      termination,
    });
  }
}

async function* scanRowsFromTasks<T, Task extends ScanSourceTask>(
  fileIO: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<object>,
  outputInput: ScanOutputInput<T, Task>,
  prepare: () => ScanSource<Task> | undefined | Promise<undefined>,
  restrictions?: ScanReadRestrictions,
  sequenceFor?: (task: Task) => Promise<bigint | undefined>,
  rowLimit = options.limit === undefined
    ? undefined : new ScanRowLimit(options.limit),
): AsyncGenerator<T, void, unknown> {
  options.signal?.throwIfAborted();
  const scheduling = scanScheduling(
    prefersRangeReadAhead(fileIO, metadata.location),
    options, rowLimit !== undefined,
    restrictions !== undefined,
  );
  const prepared = rowLimit?.remaining === 0 ? undefined : prepare();
  const source = prepared instanceof Promise ? await prepared : prepared;
  if (!source) {
    const output = typeof outputInput === 'function'
      ? await outputInput() : outputInput;
    const tail = output.finish?.();
    if (tail !== undefined) {
      yield tail;
    }
    return;
  }
  const { tasks, scan, planner, readAhead } = await openScan(
    withReadObserver(fileIO, options.readObserver),
    metadata,
    scheduling.options,
    outputInput,
    source,
    restrictions,
    {
      limited: rowLimit !== undefined,
      remainingRows: () => rowLimit?.remaining ?? Infinity,
      fileConcurrency: scheduling.fileConcurrency,
      rowGroupConcurrency: scheduling.rowGroupConcurrency,
      limitByRows: scheduling.limitByRows,
      smallFilesAhead: scheduling.smallFilesAhead,
    },
  );
  const { signal, output } = scan;

  for await (const read of preparedTasks(
    tasks,
    (task, demand) => {
      options.dataFileObserver?.(task.file.path);
      return planner.prepare(task, demand);
    },
    readAhead,
  )) {
    signal?.throwIfAborted();
    if (read.countedRows !== undefined) {
      if (read.countedRows !== 0n) {
        if (!output.countFile) {
          throw new IcebergError(
            'INTERNAL_ERROR',
            'Scan output cannot accept a file row count',
          );
        }
        output.countFile(read.countedRows);
      }
      output.finishTask?.(read.task);
      continue;
    }
    try {
      if (yield* emitTaskBatches(
        read, scan, planner.outputLineage, sequenceFor, rowLimit,
      )) {
        return;
      }
    } finally {
      const { streamedPositionDeletes } = read.deletes;
      if (streamedPositionDeletes.length) {
        const streams = positionStreams ??=
          await import('../delete-files/position-stream.js');
        await streams.closePositionDeleteStreams(streamedPositionDeletes);
      }
    }
    output.finishTask?.(read.task);
  }
  signal?.throwIfAborted();
  const tail = output.finish?.();
  if (tail !== undefined) {
    yield tail;
  }
  const workers = planner.enableWorkers();
  if (workers) {
    await workers;
  }
}
