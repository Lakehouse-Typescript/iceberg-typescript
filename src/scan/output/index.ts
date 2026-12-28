import { scanRowBatch } from '../../rows/batches.js';
import type { Row } from '../../rows/index.js';
import type {
  ColumnExclusions,
  RowBatch,
  RowBatchColumns,
  ScanRowsItem,
} from '../../rows/batches.js';
import type { ScanSourceTask } from '../planning/index.js';
import type { LongLike } from '../../metadata/index.js';
import { ColumnBatchBuffer } from './batch-buffer.js';
import type { ColumnBatch, NativeColumnBatch }
  from './batch-buffer.js';
import {
  bindBatchSelection,
  selectedColumnBatches,
  unfilteredColumnBatches,
} from './column-batches.js';
import type { ColumnSelection } from '../column-selection.js';

export type { ColumnBatch, NativeColumnBatch }
  from './batch-buffer.js';

export { columnSelection } from '../column-selection.js';
export type { ColumnSelection } from '../column-selection.js';
export { projectedFields, projectRow } from '../projection.js';

export interface ScanOutput<T, Task extends ScanSourceTask = ScanSourceTask> {
  row(
    row: Row,
    task: Task,
    position: bigint,
  ): T | undefined;
  rowBatches?: {
    enabled: boolean;
    cancellable?: true;
    rewriteColumns?: true;
    map?(
      row: Row,
      task: Task,
      position: bigint,
    ): Row | undefined;
    wrap(batch: RowBatch): T;
  };
  countFile?(rowCount: bigint): void;
  columns?(
    source: RowBatchColumns,
    exclusions?: ColumnExclusions,
    selection?: ColumnSelection,
  ): Iterable<T, unknown, unknown>;
  remainingRows?(): number;
  nativeColumns?: true;
  decimalCoefficients?: boolean;
  retainFileUris?: true;
  positioned?: boolean;
  /** Consume a batch in physical order, before applying position deletes. */
  positionedColumns?(
    source: RowBatchColumns,
    task: Task,
    start: bigint,
    exclusions: ColumnExclusions | undefined,
  ): void;
  finishTask?(task: Task): void;
  finish?(): T | undefined;
}

/** Streaming output whose writer can load while the scan plan is read. */
export type ScanOutputInput<T, Task extends ScanSourceTask> =
  ScanOutput<T, Task> | (() => Promise<Omit<
    ScanOutput<T, Task>, 'countFile' | 'finishTask' | 'positioned'
  >>);

export const rowScanOutput: ScanOutput<Row> = {
  row: (row) => row,
};

type ColumnScanOutput<Batch = ColumnBatch> = ScanOutput<Batch> &
  Required<Pick<ScanOutput<Batch>, 'columns' | 'finish'>> & {
    hasBufferedRows(): boolean;
  };

export function columnScanOutput(
  batchSize?: number,
  signal?: AbortSignal,
  limit?: LongLike,
): ColumnScanOutput;
export function columnScanOutput(
  batchSize: number | undefined,
  signal: AbortSignal | undefined,
  limit: LongLike | undefined,
  useNativeColumns: true,
): ColumnScanOutput<NativeColumnBatch>;
export function columnScanOutput(
  batchSize = 16_384,
  signal?: AbortSignal,
  limit?: LongLike,
  useNativeColumns?: boolean,
): ColumnScanOutput<NativeColumnBatch> {
  const buffer = new ColumnBatchBuffer(batchSize, limit);
  return {
    ...(limit !== undefined && {
      remainingRows: () => buffer.remaining - buffer.rowCount,
    }),
    hasBufferedRows() {
      return buffer.rowCount !== 0;
    },
    row(row) {
      signal?.throwIfAborted();
      if (!buffer.remaining) {
        return;
      }
      const layout = buffer.fields ?? buffer.initialize(Object.keys(row));
      for (const column of layout) {
        column.values.push(row[column.name]);
      }
      if (++buffer.rowCount === buffer.capacity) {
        return buffer.flush(layout);
      }
    },
    *columns(
      source,
      exclusions,
      selection,
    ): Generator<NativeColumnBatch, void, unknown> {
      if (!buffer.remaining) {
        return;
      }
      const selectedNames = selection?.names ?? source.names;
      const layout = buffer.fields ?? buffer.initialize(selectedNames);
      const order = buffer.orderFor(selectedNames);
      const directDelete =
        useNativeColumns && !exclusions && selection?.directDelete;
      if (directDelete) {
        const mask = source.excludeInt32?.(
          directDelete.index,
          directDelete.members,
        );
        if (mask) {
          exclusions = mask;
          selection = undefined;
        }
      }
      const batch = {
        buffer, source, layout, order, exclusions, signal, useNativeColumns,
      };
      if (selection) {
        yield* selectedColumnBatches(batch, selection);
      } else {
        yield* unfilteredColumnBatches(batch);
      }
    },
    finish() {
      if (buffer.fields && buffer.rowCount) {
        return buffer.flush(buffer.fields);
      }
    },
  };
}

type BatchedRowsOutput = ScanOutput<ScanRowsItem> &
  Required<Pick<ScanOutput<ScanRowsItem>, 'rowBatches'>>;

export function batchedRowsOutput(): BatchedRowsOutput {
  return {
    row: rowScanOutput.row,
    rowBatches: {
      enabled: true,
      cancellable: true,
      wrap: (batch) => ({ [scanRowBatch]: batch }),
    },
  };
}

export function countingOutput(
  signal: AbortSignal | undefined,
  add: (rows: bigint) => void,
): ScanOutput<never> {
  let batches: ColumnScanOutput | undefined;
  const targets: readonly unknown[][] = [];
  return {
    row() {
      add(1n);
      return undefined;
    },
    countFile: add,
    // Consume batches for their counts without emitting rows.
    // oxlint-disable-next-line eslint/require-yield
    *columns(source, exclusions, selection) {
      if (selection && selection.names.length === 0) {
        const input = new Array<unknown>(source.names.length);
        let matched = 0;
        let selectBatch = bindBatchSelection(source, selection);
        for (let offset = 0; offset < source.rowCount;) {
          const length = Math.min(4096, source.rowCount - offset);
          const mask = exclusions?.(offset, length)?.mask;
          if (selectBatch) {
            signal?.throwIfAborted();
            const selected = selectBatch(targets, length, mask);
            if (selected !== undefined) {
              matched += selected;
              offset += length;
              continue;
            }
            selectBatch = undefined;
          }
          for (let row = 0; row < length; row++) {
            signal?.throwIfAborted();
            source.readRow(input);
            if (!mask?.[row] && selection.append(input, targets)) {
              matched++;
            }
          }
          offset += length;
        }
        add(BigInt(matched));
        return;
      }
      if (!selection && source.names.length === 0) {
        let matched = source.rowCount;
        if (exclusions) {
          for (let offset = 0; offset < source.rowCount; offset += 4096) {
            signal?.throwIfAborted();
            matched -=
              exclusions(offset, Math.min(4096, source.rowCount - offset))
                ?.count ?? 0;
          }
        }
        add(BigInt(matched));
        return;
      }
      const output = (batches ??= columnScanOutput(undefined, signal));
      for (const { rowCount } of output.columns(
        source,
        exclusions,
        selection,
      )) {
        add(BigInt(rowCount));
      }
    },
    finish() {
      const batch = batches?.finish();
      if (batch) {
        add(BigInt(batch.rowCount));
      }
      return undefined;
    },
  };
}
