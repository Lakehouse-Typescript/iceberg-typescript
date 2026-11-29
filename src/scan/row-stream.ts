import { cancellableReadIterator } from '../io/file-io.js';
import { iterateScanRows, scanRowBatch } from '../rows/batches.js';
import type { ScanRowsItem } from '../rows/batches.js';
import { checkBatchSize, scanNeedsCancellation } from './options.js';
import type {
  ScanScheduling, RowBatchScanOptions, ScanOptions,
} from './options.js';
import { batchedRowsOutput, rowScanOutput } from './output.js';
import type { ScanOutput } from './output.js';

export function cancellableScan<
  T,
  Options extends ScanScheduling,
  Result = void,
>(
  options: Options,
  open: (options: Options) => AsyncGenerator<T, Result, unknown>,
): AsyncGenerator<T, Result, unknown> {
  if (!scanNeedsCancellation(options)) {
    return open(options);
  }
  return cancellableReadIterator(options.signal, (signal) =>
    open({ ...options, signal }),
  );
}

export function streamScanRows(
  options: ScanOptions,
  open: <T>(output: ScanOutput<T>) => AsyncGenerator<T, void, unknown>,
): AsyncGenerator<Record<string, unknown>, unknown, unknown> {
  if (options.filter) {
    return open(rowScanOutput);
  }
  const output = batchedRowsOutput();
  return iterateScanRows(
    open(output),
    () => output.rowBatches.enabled,
    options.signal,
  );
}

export async function* streamScanRowBatches(
  { batchSize = 4096, signal }: RowBatchScanOptions,
  open: <T>(output: ScanOutput<T>) => AsyncGenerator<T, void, unknown>,
): AsyncGenerator<Record<string, unknown>[], void, unknown> {
  checkBatchSize(batchSize);
  signal?.throwIfAborted();
  const output = batchedRowsOutput();
  let batch: Record<string, unknown>[] = [];
  for await (const item of open<ScanRowsItem>(output)) {
    if (!(scanRowBatch in item)) {
      batch.push(item);
      if (batch.length !== batchSize) {
        continue;
      }
      yield batch;
      signal?.throwIfAborted();
      batch = [];
      continue;
    }
    const source = item[scanRowBatch];
    const append = source.readRows?.();
    if (append) {
      let done: boolean;
      do {
        done = append(batch, batchSize);
        if (batch.length === batchSize) {
          yield batch;
          signal?.throwIfAborted();
          batch = [];
        }
      } while (!done);
      continue;
    }
    for (const row of source) {
      batch.push(row);
      if (batch.length !== batchSize) {
        continue;
      }
      yield batch;
      signal?.throwIfAborted();
      batch = [];
    }
  }
  signal?.throwIfAborted();
  if (batch.length) {
    yield batch;
    signal?.throwIfAborted();
  }
}
