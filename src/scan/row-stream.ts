import { cancellableReadIterator } from '../io/files/file-io.js';
import { iterateScanRows, scanRowBatch } from '../rows/batches.js';
import type { Row, RowBatchStream, RowStream } from '../rows/index.js';
import type { ScanRowsItem } from '../rows/batches.js';
import { checkBatchSize, scanNeedsCancellation } from './planning/options.js';
import type {
  ScanScheduling, RowBatchScanOptions, ScanOptions,
} from './planning/options.js';
import { batchedRowsOutput, rowScanOutput } from './output/index.js';
import type { ScanOutput } from './output/index.js';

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

export function streamScanRows<
  TFilter extends object = Row,
  TOutput extends object = TFilter,
>(
  options: ScanOptions<TFilter>,
  open: <T>(output: ScanOutput<T>) => AsyncGenerator<T, void, unknown>,
): RowStream<TOutput>;
export function streamScanRows<TFilter extends object = Row>(
  options: ScanOptions<TFilter>,
  open: <T>(output: ScanOutput<T>) => AsyncGenerator<T, void, unknown>,
): RowStream<object> {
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

export function streamScanRowBatches<
  TFilter extends object = Row,
  TOutput extends object = TFilter,
>(
  options: RowBatchScanOptions<TFilter>,
  open: <T>(output: ScanOutput<T>) => AsyncGenerator<T, void, unknown>,
): RowBatchStream<TOutput>;
export async function* streamScanRowBatches<TFilter extends object = Row>(
  { batchSize = 16_384, signal }: RowBatchScanOptions<TFilter>,
  open: <T>(output: ScanOutput<T>) => AsyncGenerator<T, void, unknown>,
): RowBatchStream<object> {
  checkBatchSize(batchSize);
  signal?.throwIfAborted();
  const output = batchedRowsOutput();
  let batch: Row[] = [];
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
