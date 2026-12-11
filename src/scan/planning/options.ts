import { IcebergError } from '../../errors.js';
import { checksRangeSize, type FileIO } from '../../io/files/file-io.js';
import { readLimit } from '../../io/read/limits.js';
import type { ColumnReference } from '../../metadata/schema/fields.js';
import type { LongLike } from '../../metadata/index.js';
import { asLong } from '../../metadata/schema/values.js';
import type { OrcReadOptions } from '../../orc/read/encryption.js';
import type { PlanOptions } from './index.js';
import type { Row } from '../../rows/index.js';
import type { ScanExecutionMetricsReporter } from '../metadata/metrics.js';

export interface ScanScheduling {
  signal?: AbortSignal | undefined;
  /**
   * Maximum number of Parquet scan tasks reading ahead, including the active
   * task. Defaults to 8 for checked remote ranges when the scan is unbounded
   * or its row limit can guide read-ahead, and 1 otherwise.
   */
  fileConcurrency?: number;
  /**
   * Maximum number of Parquet row groups reading ahead per task. Defaults to 1.
   */
  rowGroupConcurrency?: number;
}

export type ScanFilter<TRow extends object> = {
  filter(row: TRow): boolean;
}['filter'];

export interface ScanOptions<TRow extends object = Row> extends
  Omit<PlanOptions, 'ignoreResiduals' | 'statsFields'>, ScanScheduling {
  columns?: readonly ColumnReference[];
  lineage?: boolean;
  /** Maximum number of visible rows after filtering and deletes. */
  limit?: LongLike | undefined;
  /** Advisory row target for remote scan planning. */
  minRowsRequested?: LongLike | undefined;
  filter?: ScanFilter<TRow>;
  orc?: OrcReadOptions;
  /** Observe bytes returned by storage reads during this scan. */
  readObserver?: (path: string, bytes: number) => void;
  /** Observe data file paths passed to the scan task reader. */
  dataFileObserver?: (path: string) => void;
  /** Receive aggregate metrics when a scan iterator closes. */
  executionMetricsReporter?: ScanExecutionMetricsReporter;
}

export interface ScanBatchOptions {
  batchSize?: number;
}

export type ArrowStringEncoding = 'utf8' | 'dictionary';

export interface ColumnScanOptions<TRow extends object = Row>
  extends ScanOptions<TRow>, ScanBatchOptions {
  /** Use unscaled bigints for eligible Parquet decimal columns. */
  decimalRepresentation?: 'coefficient';
  /** Arrow encoding for top-level string fields. Defaults to dictionary. */
  arrowStringEncoding?: ArrowStringEncoding;
}

export interface ColumnPartitionObservers extends Pick<
  ColumnScanOptions, 'readObserver' | 'dataFileObserver' | 'metricsReporter'
> {
  /** Receive the number of visible rows consumed by each partition program. */
  partitionRows?: (rows: bigint) => void;
}

export interface RowBatchScanOptions<TRow extends object = Row>
  extends ScanOptions<TRow>, ScanBatchOptions {}

export type CountRowsOptions = Omit<
  ScanOptions,
  'columns' | 'limit' | 'executionMetricsReporter'
>;

export function scanLimit(limit: LongLike | undefined): LongLike | undefined {
  if (typeof limit === 'bigint') {
    if (limit < 0n) {
      throw new IcebergError('INVALID_ARGUMENT', 'limit must be nonnegative');
    }
    const count = asLong(limit, 'limit');
    return count <= Number.MAX_SAFE_INTEGER ? Number(count) : count;
  }
  if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'limit must be a non-negative safe integer',
    );
  }
  return limit;
}

export class ScanRowLimit {
  private count: LongLike;

  constructor(limit?: LongLike) {
    this.count = scanLimit(limit) ?? Infinity;
  }

  get remaining(): number {
    return typeof this.count === 'number'
      ? this.count
      : Math.min(Number(this.count), Number.MAX_SAFE_INTEGER);
  }

  consume(rows: number): void {
    this.count = typeof this.count === 'bigint'
      ? this.count - BigInt(rows)
      : this.count - rows;
  }
}

export function checkBatchSize(batchSize: number): void {
  if (!Number.isInteger(batchSize) || batchSize < 1 || batchSize > 0xffffffff) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'batchSize must be a positive array length',
    );
  }
}

export function checkConcurrency(
  name: 'fileConcurrency' | 'rowGroupConcurrency',
  value: number | undefined,
): number {
  return readLimit(value ?? undefined, 1, name);
}

export function scanNeedsCancellation(
  options: ScanScheduling,
): boolean {
  return (
    options.signal !== undefined ||
    (options.fileConcurrency ?? 1) > 1 ||
    (options.rowGroupConcurrency ?? 1) > 1
  );
}

export function prefersRangeReadAhead(io: FileIO, location: string): boolean {
  try {
    return checksRangeSize(io, location);
  } catch {
    // A table location can use a different scheme from its data files.
    return false;
  }
}
