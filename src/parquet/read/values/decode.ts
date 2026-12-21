import type { Row } from '../../../rows/index.js';
import { withIcebergErrorCode } from '../../../errors.js';
import type { RangeFile } from '../../../io/files/file-io.js';
import {
  bufferRangeFile,
  cancellableReadIterator,
} from '../../../io/files/file-io.js';
import { withRangeReadBudget } from '../../../io/read/budget.js';
import type { LongLike, Schema, SchemaInput } from '../../../metadata/index.js';
import { cloneSchema } from '../../../metadata/schema/schema.js';
import type {
  ParquetReadAheadLimitOptions, ParquetReadLimitOptions, RangeReadLimitOptions,
} from '../../../io/read/limits.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import { ScanRowLimit } from '../../../scan/planning/options.js';
import {
  iterateScanRows,
  scanRowBatch,
  takeBatchRows,
} from '../../../rows/batches.js';
import type { RowBatch } from '../../../rows/batches.js';

let plaintext: Promise<typeof import('../plaintext.js')> | undefined;
function readPlaintext() {
  return (plaintext ??= import('../plaintext.js'));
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
  rows: Row[],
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
  schema: SchemaInput,
  options: ParquetReadOptions = {},
): Promise<Row[]> {
  const requested = cloneSchema(schema);
  const { decodeParquetBatches } = await readPlaintext();
  let rows: Row[] | undefined;
  for await (const batch of decodeParquetBatches(bytes, requested, options)) {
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
  schema: SchemaInput,
  options: ParquetFileReadOptions = {},
): Promise<Row[]> {
  const requested = cloneSchema(schema);
  let prepared: AsyncIterable<RowBatch, void, unknown> | undefined;
  const { limit, ...projection } = options;
  const keys = Reflect.ownKeys(options);
  const nameMapping = Object.getOwnPropertyDescriptor(options, 'nameMapping');
  const simplePrefixRead =
    Object.getPrototypeOf(options) === Object.prototype &&
    options.parquetReadSignal === undefined &&
    options.identity === undefined &&
    Object.hasOwn(options, 'limit') &&
    (keys.length === 1 ||
      (keys.length === 2 && nameMapping?.enumerable === true &&
        Object.hasOwn(nameMapping, 'value')));
  if (typeof limit === 'number' && Number.isSafeInteger(limit) &&
    limit > 0 && limit <= 8192 && simplePrefixRead) {
    const { openParquetPrefixRows, parquetPrefixFooterWindow } =
      await readPlaintext();
    if (ranges.size > parquetPrefixFooterWindow) {
      const result = await openParquetPrefixRows(
        bufferRangeFile(ranges), requested, limit, projection,
      );
      if (Array.isArray(result)) {
        return result;
      }
      prepared = result;
    }
  }
  const rows: Row[] = [];
  for await (const { [scanRowBatch]: batch } of readBatches(
    ranges,
    requested,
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
  schema: SchemaInput,
  options: ParquetFileReadOptions = {},
): AsyncGenerator<Row, void, unknown> {
  const requested = cloneSchema(schema);
  const open = (projection: ParquetFileReadOptions) =>
    iterateScanRows(readBatches(ranges, requested, projection), () => true);
  if (options.limit === undefined) {
    return open(options);
  }
  return cancellableReadIterator(options.parquetReadSignal, (signal) =>
    open({ ...options, parquetReadSignal: signal }),
  );
}
