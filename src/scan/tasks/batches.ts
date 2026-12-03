import type { ScanSourceTask, FileScanRange } from '../planning/index.js';
import type { Field } from '../../metadata/index.js';
import type { ReadProjection } from '../../io/read/projection.js';
import type { splitParquetReaders } from '../../parquet/read/file/splits.js';
import { IcebergError } from '../../errors.js';
import type { RowBatch } from '../../rows/batches.js';
import { fileReadTypeContext } from '../../io/read/types.js';
import { readRowBatches } from '../../io/read/data-file.js';
import { readBudgetLimit } from '../../io/read/budget.js';
import { combineReadSignals, withReadSignal } from '../../io/files/file-io.js';
import type { ScanContext } from './types.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export function openTaskBatches<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  splitReaders: ReturnType<typeof splitParquetReaders>,
  task: Task,
  fields: Field[],
  dataRead: ReadProjection,
  range: FileScanRange | undefined,
): AsyncGenerator<RowBatch, void, unknown> {
  const {
    fileIO, scanIO, signal, options, schema, metadata, restrictions,
  } = scan;
  const { file } = task;
  const taskSchema = { ...schema, fields };
  if (file.format === 'PARQUET' && signal) {
    dataRead.parquetReadSignal = signal;
  }
  // Fetching a small object once avoids the footer and column requests of a
  // full scan.
  if (
    file.format === 'PARQUET' &&
    file.fileSize > 0n &&
    file.fileSize <= Math.min(bytesPerMebibyte, readBudgetLimit(scanIO)) &&
    file.keyMetadata == null &&
    /^[a-z][a-z0-9+.-]*:\/\//i.test(file.path) &&
    !/^file:/i.test(file.path) &&
    !range &&
    !task.residual &&
    !restrictions &&
    !options.where &&
    !options.filter &&
    options.columns === undefined &&
    options.limit === undefined
  ) {
    dataRead.parquetReadWhole = true;
    return readRowBatches(
      scanIO,
      file,
      taskSchema,
      dataRead,
      options.encryption,
      metadata,
    );
  }
  let dataIO = scanIO;
  let dataSignal: AbortSignal | undefined;
  const groupConcurrency = Math.min(
    scan.rowGroupConcurrency,
    scan.remaining(),
  );
  if (
    file.format === 'PARQUET' &&
    (options.fileConcurrency ?? 1) === 1 &&
    groupConcurrency === 1
  ) {
    dataRead.parquetSerialDecode = true;
  }
  if (task.file.format === 'PARQUET' && groupConcurrency > 1) {
    // The reader aborts this controller to cancel the task's pending row
    // group reads.
    const groupReadController = new AbortController();
    dataRead.parquetRowGroupConcurrency = groupConcurrency;
    dataRead.cancelParquetReads = () => groupReadController.abort();
    dataSignal = combineReadSignals(signal, groupReadController.signal);
    dataIO = withReadSignal(fileIO, dataSignal);
  }
  if (dataSignal) {
    dataRead.parquetReadSignal = dataSignal;
  }
  const readBatches = () =>
    readRowBatches(
      dataIO,
      task.file,
      taskSchema,
      dataRead,
      options.encryption,
      metadata,
    );
  if (!range || !splitReaders) {
    return readBatches();
  }
  return (async function* () {
    // Splits of one file share an open reader and its footer.
    const read = await splitReaders(task.file);
    if (read) {
      yield* read(taskSchema, {
        ...dataRead,
        [fileReadTypeContext]: {
          path: file.path,
          version: metadata['format-version'],
        },
      }, dataSignal);
    } else {
      yield* readBatches();
    }
  })();
}

/** Validates a split range. Only Parquet files can be read in splits. */
export function checkedScanRange({
  file,
  range,
}: ScanSourceTask): FileScanRange | undefined {
  if (
    range &&
    (file.format !== 'PARQUET' ||
      file.columnFiles?.length ||
      typeof range.start !== 'bigint' ||
      typeof range.length !== 'bigint' ||
      range.start < 0n ||
      range.length <= 0n ||
      range.start + range.length > file.fileSize)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid Parquet scan range for ${file.path}`,
    );
  }
  return range;
}
