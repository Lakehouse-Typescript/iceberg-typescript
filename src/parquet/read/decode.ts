import { withIcebergErrorCode } from '../../errors.js';
import type { RangeFile } from '../../io/file-io.js';
import { bufferRangeFile, cancellableReadIterator } from '../../io/file-io.js';
import { withRangeReadBudget } from '../../io/read-budget.js';
import type { LongLike, Schema } from '../../metadata/index.js';
import type {
  ParquetReadAheadLimitOptions, ParquetReadLimitOptions, RangeReadLimitOptions,
} from '../../io/read-limits.js';
import type { ParquetReadProjection } from '../../io/read-projection.js';
import { ScanRowLimit } from '../../scan/options.js';
import {
  iterateScanRows,
  scanRowBatch,
  takeBatchRows,
} from '../../rows/batches.js';
import type { RowBatch } from '../../rows/batches.js';

let plaintext: Promise<typeof import('./plaintext.js')> | undefined;
function readPlaintext() {
  return (plaintext ??= import('./plaintext.js'));
}

type ParquetLimits = ParquetReadLimitOptions & ParquetReadAheadLimitOptions;

export type ParquetReadOptions = ParquetReadProjection<ParquetLimits>;

export interface ParquetFileReadOptions extends
  ParquetReadProjection<ParquetLimits & RangeReadLimitOptions> {
  /** Maximum number of rows to return. Zero skips all file reads. */
  limit?: LongLike;
}

function appendParquetRows(
  batch: RowBatch,
  rows: Record<string, unknown>[],
): void {
  const append = batch.readRows?.();
  if (append) {
    append(rows, Infinity);
  } else {
    for (const row of batch) {
      rows.push(row);
    }
  }
}

export async function decodeParquet(
  bytes: Uint8Array,
  schema: Schema,
  options: ParquetReadOptions = {},
): Promise<Record<string, unknown>[]> {
  const { decodeParquetBatches } = await readPlaintext();
  let rows: Record<string, unknown>[] | undefined;
  for await (const batch of decodeParquetBatches(bytes, schema, options)) {
    if (!rows && Array.isArray(batch)) {
      rows = batch;
    } else {
      appendParquetRows(batch, rows ??= []);
    }
  }
  return rows ?? [];
}

async function* readBatches(
  ranges: RangeFile,
  schema: Schema,
  options: ParquetFileReadOptions,
  bufferSmallGroups = false,
  prepared?: AsyncIterable<RowBatch, void, unknown>,
): AsyncGenerator<{ [scanRowBatch]: RowBatch }, void, unknown> {
  options.parquetReadSignal?.throwIfAborted();
  const { limit, ...projection } = options;
  let remaining: ScanRowLimit | undefined;
  try {
    remaining = limit === undefined ? undefined : new ScanRowLimit(limit);
  } catch (cause) {
    throw withIcebergErrorCode(
      new RangeError('Invalid Parquet row limit', { cause }),
      'INVALID_ARGUMENT',
    );
  }
  if (remaining?.remaining === 0) {
    return;
  }
  const { decodeParquetFileBatches } = await readPlaintext();
  const batches = prepared ?? decodeParquetFileBatches(
    bufferRangeFile(withRangeReadBudget(
      ranges, projection.readLimits?.inFlightReadBytes,
    )),
    schema,
    { ...projection, parquetFilePrefix: remaining?.remaining },
    bufferSmallGroups,
  );
  for await (const batch of batches) {
    const count = batch.rowCount;
    if (remaining && count !== undefined && count <= remaining.remaining) {
      yield { [scanRowBatch]: batch };
      remaining.consume(count);
    } else {
      yield {
        [scanRowBatch]: remaining ? takeBatchRows(batch, remaining) : batch,
      };
    }
    if (remaining?.remaining === 0) {
      return;
    }
  }
}

/** Reads the requested rows from a range source into an array. */
export async function decodeParquetFileRows(
  ranges: RangeFile,
  schema: Schema,
  options: ParquetFileReadOptions = {},
): Promise<Record<string, unknown>[]> {
  let prepared: AsyncIterable<RowBatch, void, unknown> | undefined;
  const { limit } = options;
  if (typeof limit === 'number' && Number.isSafeInteger(limit) &&
    limit > 0 && limit <= 8192 && Reflect.ownKeys(options).length === 1 &&
    Object.hasOwn(options, 'limit') &&
    Object.getPrototypeOf(options) === Object.prototype &&
    options.parquetReadSignal === undefined) {
    const { openParquetPrefixRows, parquetPrefixFooterWindow } =
      await readPlaintext();
    if (ranges.size > parquetPrefixFooterWindow) {
      const result = await openParquetPrefixRows(
        bufferRangeFile(ranges), schema, limit,
      );
      if (Array.isArray(result)) {
        return result;
      }
      prepared = result;
    }
  }
  const rows: Record<string, unknown>[] = [];
  for await (const { [scanRowBatch]: batch } of readBatches(
    ranges,
    schema,
    options,
    true,
    prepared,
  )) {
    appendParquetRows(batch, rows);
  }
  return rows;
}

export function decodeParquetFile(
  ranges: RangeFile,
  schema: Schema,
  options: ParquetFileReadOptions = {},
): AsyncGenerator<Record<string, unknown>, void, unknown> {
  const open = (projection: ParquetFileReadOptions) =>
    iterateScanRows(readBatches(ranges, schema, projection), () => true);
  if (options.limit === undefined) {
    return open(options);
  }
  return cancellableReadIterator(options.parquetReadSignal, (signal) =>
    open({ ...options, parquetReadSignal: signal }),
  );
}
