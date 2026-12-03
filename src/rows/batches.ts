import type { Row, RowStream } from './index.js';
import { IcebergError } from '../errors.js';
import type { PackedUtf8, Utf8Span } from './packed-utf8.js';
import type { IntegerMembership, StringMembership }
  from '../predicate/index.js';
import type { ScanRowLimit } from '../scan/planning/options.js';

export type IntegerSelection = {
  readonly index: number;
  readonly outputs: readonly number[];
} & (
  | { readonly lower: number; readonly upper: number }
  | Omit<IntegerMembership, 'id'>
);

export type StringSelection = Omit<StringMembership, 'id'> & {
  readonly index: number;
  readonly outputs: readonly number[];
};

export interface Utf8ColumnSlice {
  readonly length: number;
  readonly spans: readonly Utf8Span[];
}

export interface NullableInt32Slice {
  readonly length: number;
  readonly intValues: Int32Array;
  readonly nullBitmap?: Uint8Array;
  readonly nullCount: number;
}

export interface PackedUtf8List {
  readonly length: number;
  readonly elementId: number | undefined;
  readonly valueOffsets: Int32Array;
  readonly nullCount: number;
  readonly nullBitmap?: Uint8Array;
  readonly elements: PackedUtf8;
}

export interface Utf8ListSpan {
  readonly packed: PackedUtf8List;
  readonly start: number;
  readonly end: number;
}

export interface Utf8ListSlice {
  readonly length: number;
  readonly lists: readonly Utf8ListSpan[];
}

export type NativePrimitive = Int32Array | Utf8ColumnSlice | NullableInt32Slice;

export interface NativeStructSlice {
  readonly length: number;
  readonly struct: readonly NativePrimitive[];
  readonly nullCount: number;
  readonly nullBitmap?: Uint8Array;
}

export interface SelectedInt32Slice {
  readonly selectedInt32: Int32Array;
  /** A byte of 0 for each visible row and 1 for each excluded row. */
  readonly mask: Uint8Array;
  /** Number of visible rows. */
  readonly length: number;
}

export type NativeColumnPart =
  | readonly unknown[]
  | NativePrimitive
  | BigInt64Array
  | Utf8ListSlice
  | NativeStructSlice
  | SelectedInt32Slice;

/** Supplies schema-absent columns, with exclusions applied for longs. */
export type MissingNativeColumn = (
  index: number,
) => NativeColumnPart | undefined;

export interface ColumnReadStages {
  readonly range?: { index: number; lower: number; upper: number };
  readonly filter: readonly number[];
  readonly projection: readonly number[];
  matches(row: readonly unknown[]): boolean;
}

interface BatchColumnCursor {
  readonly names: readonly string[];
  readonly rowCount: number;
  appendTo(
    targets: readonly unknown[][],
    count: number,
    excluded?: Uint8Array,
  ): void;
  readRow(target: unknown[]): void;
  readSelectedRow?(target: unknown[], stages: ColumnReadStages): boolean;
  /**
   * Verifies any unread framing after all rows in the batch have been consumed.
   */
  finish?(): void;
}

interface OwnedBatchColumns {
  /**
   * Borrowed required INT32 columns in output order. Copy them before returning
   * them to the caller.
   */
  readonly directInts?: readonly Int32Array[];
  /**
   * Consumes the whole batch when its integer columns can be given to the
   * caller as independent buffers.
   */
  takeOwnedInts?(count: number): readonly Int32Array[] | undefined;
  /** Consumes count rows into independently owned, populated columns. */
  takeColumns?(count: number): unknown[][];
}

interface NativeBatchColumns {
  readonly nativeFragments?: true;
  /**
   * Consumes count rows, returning visible values. A buffered caller must copy
   * fragments before returning them. Parquet can fill schema-absent columns
   * with the supplied native values.
   */
  takeNativeColumns?(
    count: number,
    buffered: boolean,
    excluded?: ExcludedRows,
    missing?: MissingNativeColumn,
  ): NativeColumnPart[] | undefined;
}

export interface SelectableBatchColumns {
  /**
   * Consumes the requested rows and appends at most maxMatches of the matching
   * rows.
   */
  selectIntegers?(
    selection: IntegerSelection,
    targets: readonly unknown[][],
    count: number,
    excluded?: Uint8Array,
    maxMatches?: number,
  ): number | undefined;
  selectStrings?(
    selection: StringSelection,
    targets: readonly unknown[][],
    count: number,
    excluded?: Uint8Array,
    maxMatches?: number,
  ): number | undefined;
  /** Consumes a sorted page up to the input and output limits. */
  takeSortedInt32?(
    selection: IntegerSelection,
    count: number,
    maxMatches: number,
    ownLength?: number,
  ): { consumed: number; columns: readonly Int32Array[] } | undefined;
  /**
   * Builds a mask for a required physical integer column without consuming the
   * batch.
   */
  excludeInt32?(
    index: number,
    members: IntegerMembership['members'],
  ): ColumnExclusions | undefined;
}

export interface RowBatchColumns extends BatchColumnCursor,
  OwnedBatchColumns, NativeBatchColumns, SelectableBatchColumns {}

export type RewriteColumns = Pick<RowBatchColumns, 'names' | 'rowCount'> & {
  appendTo(targets: readonly unknown[][], count: number): void;
};

export type RowBatchSelector = (row: Row, offset: number) => Row | undefined;
export type RowBatchAppender = (target: Row[], capacity: number) => boolean;

export interface RowBatch extends Iterable<Row, unknown, unknown> {
  readonly rowCount?: number;
  /**
   * Count-only batch whose rows satisfy the predicate without reading column
   * data.
   */
  readonly matchingRowCount?: number;
  readColumns?(plainNative?: boolean): RowBatchColumns;
  selectIntegerRows?(
    selection: IntegerSelection,
    exclusions?: ColumnExclusions,
  ): RowBatch | undefined;
  readRewriteColumns?(): RewriteColumns | undefined;
  /**
   * Opens a cursor that appends up to capacity rows in total and returns true
   * on exhaustion.
   */
  readRows?(select?: RowBatchSelector): RowBatchAppender;
}

export async function* rowsFromBatches(
  batches: AsyncIterable<RowBatch, unknown, unknown>,
): RowStream<Row, void> {
  for await (const batch of batches) {
    for (const row of batch) {
      yield row;
    }
  }
}

type RowResult = IteratorResult<Row, unknown>;

export const scanRowBatch = Symbol('scan row batch');
export type ScanRowsItem = Row | { [scanRowBatch]: RowBatch };

export const writeRowBatches = Symbol('write row batches');
export interface ScannedWriteRows {
  readonly [writeRowBatches]: AsyncIterable<ScanRowsItem, unknown, unknown>;
}

const scannedWriteInputs = new WeakSet<object>();

export function writeRowsFromScan(
  batches: ScannedWriteRows[typeof writeRowBatches],
): ScannedWriteRows {
  const input = { [writeRowBatches]: batches };
  scannedWriteInputs.add(input);
  return input;
}

export function isScannedWriteRows(input: object): input is ScannedWriteRows {
  return scannedWriteInputs.has(input);
}

function isRowResult(
  result: IteratorResult<ScanRowsItem, unknown>,
): result is RowResult {
  return result.done === true || !(scanRowBatch in result.value);
}

export function iterateScanRows(
  source: AsyncGenerator<ScanRowsItem, void, unknown>,
  batchesEnabled: () => boolean,
  signal?: AbortSignal,
): AsyncGenerator<Row, void, unknown>;
export function iterateScanRows(
  source: AsyncGenerator<ScanRowsItem, unknown, unknown>,
  batchesEnabled: () => boolean,
  signal?: AbortSignal,
): AsyncGenerator<Row, unknown, unknown>;
export function iterateScanRows(
  source: AsyncGenerator<ScanRowsItem, unknown, unknown>,
  batchesEnabled: () => boolean,
  signal?: AbortSignal,
): AsyncGenerator<Row, unknown, unknown> {
  let rows: Iterator<Row, unknown, unknown> | undefined;
  let pending: Promise<void> | undefined;
  let direct = false;
  let finished = false;
  let aborted = signal?.aborted;
  const onAbort = () => {
    aborted = signal?.aborted;
  };
  signal?.addEventListener('abort', onAbort, { once: true });

  function detach(): void {
    signal?.removeEventListener('abort', onAbort);
  }

  function serialize(operation: () => Promise<RowResult>): Promise<RowResult> {
    const result = (pending ?? Promise.resolve()).then(operation);
    const settled = result.then(release, release);
    pending = settled;
    function release() {
      if (pending === settled) {
        pending = undefined;
      }
    }
    return result;
  }

  async function close(
    method: 'return' | 'throw',
    value: unknown,
  ): Promise<RowResult> {
    finished = true;
    rows = undefined;
    detach();
    const result = await source[method](value);
    return { done: true, value: result.value };
  }

  function directRow(
    result: IteratorResult<ScanRowsItem, unknown>,
  ): RowResult | Promise<RowResult> {
    if (isRowResult(result)) {
      return result;
    }
    return close(
      'throw',
      new IcebergError(
        'INTERNAL_ERROR',
        'Unexpected row batch after batch delivery was disabled',
      ),
    );
  }

  async function read(): Promise<RowResult> {
    if (finished) {
      return { done: true, value: undefined };
    }
    try {
      for (;;) {
        if (aborted) {
          signal?.throwIfAborted();
        }
        const row = rows?.next();
        if (row && !row.done) {
          return row;
        }
        rows = undefined;
        const result = await source.next();
        if (result.done) {
          finished = true;
          detach();
          return result;
        }
        if (aborted) {
          signal?.throwIfAborted();
        }
        if (scanRowBatch in result.value) {
          rows = result.value[scanRowBatch][Symbol.iterator]();
        } else {
          // The file plan has disabled batch delivery for the entire scan.
          if (!batchesEnabled()) {
            direct = true;
            detach();
          }
          return { done: false, value: result.value };
        }
      }
    } catch (error) {
      return close('throw', error);
    }
  }

  // Keep the async iterator protocol while serving a decoded batch without an
  // async generator yield per row.
  const iterator: AsyncGenerator<Row, unknown, unknown> =
    (async function* () {})();
  iterator.next = () => {
    if (!pending) {
      if (direct) {
        return source.next().then(directRow);
      }
      if (rows && !aborted) {
        try {
          const row = rows.next();
          if (!row.done) {
            return Promise.resolve(row);
          }
          rows = undefined;
        } catch (error) {
          return serialize(() => close('throw', error));
        }
      }
    }
    return serialize(read);
  };
  iterator.return = (value: unknown) =>
    !pending && direct
      ? source.return(value).then(directRow)
      : serialize(() => close('return', value));
  iterator.throw = (error: unknown) =>
    !pending && direct
      ? source.throw(error).then(directRow)
      : serialize(() => close('throw', error));
  return iterator;
}

/**
 * Rows removed from a run of a batch, as a mask indexed from the run's first
 * row.
 */
export interface ExcludedRows {
  mask: Uint8Array;
  count: number;
}
/**
 * Returns the excluded rows in a run of a batch, or undefined when none are
 * excluded.
 */
export type ColumnExclusions = (
  offset: number,
  count: number,
) => ExcludedRows | undefined;

export function visibleRows(
  batch: RowBatch,
  rowCount: number,
  exclusions: ColumnExclusions | undefined,
  select: RowBatchSelector | undefined,
): RowBatch {
  function selector(): RowBatchSelector {
    const read = select ?? ((row) => row);
    if (!exclusions) {
      return read;
    }
    let start = 0;
    let end = 0;
    let excluded: Uint8Array | undefined;
    return (row, index) => {
      if (index === end) {
        start = index;
        const length = Math.min(4096, rowCount - index);
        excluded = exclusions(start, length)?.mask;
        end = start + length;
      }
      if (!excluded?.[index - start]) {
        return read(row, index);
      }
    };
  }
  const readRows = batch.readRows;
  return {
    ...(readRows && {
      readRows(next?: RowBatchSelector) {
        const read = selector();
        let visibleIndex = 0;
        return readRows.call(
          batch,
          next
            ? (row, index) => {
                const visible = read(row, index);
                if (visible !== undefined) {
                  return next(visible, visibleIndex++);
                }
              }
            : read,
        );
      },
    }),
    [Symbol.iterator]() {
      const rows = batch[Symbol.iterator]();
      const read = selector();
      let index = 0;
      return {
        next() {
          for (;;) {
            const result = rows.next();
            if (result.done) {
              return result;
            }
            const row = read(result.value, index++);
            if (row !== undefined) {
              return row === result.value
                ? result
                : { done: false, value: row };
            }
          }
        },
      };
    },
  };
}

export function takeBatchRows(
  batch: RowBatch,
  limit: ScanRowLimit,
): RowBatch {
  const readRows = batch.readRows;
  return {
    ...(readRows && {
      readRows(select?: RowBatchSelector) {
        const append = readRows.call(batch, select);
        return (target: Row[], capacity: number) => {
          const start = target.length;
          const done = append(
            target,
            Math.min(capacity, start + limit.remaining),
          );
          limit.consume(target.length - start);
          return done || limit.remaining === 0;
        };
      },
    }),
    [Symbol.iterator]() {
      const rows = batch[Symbol.iterator]();
      return {
        next() {
          if (limit.remaining === 0) {
            return { done: true, value: undefined };
          }
          const result = rows.next();
          if (!result.done) {
            limit.consume(1);
          }
          return result;
        },
      };
    },
  };
}
