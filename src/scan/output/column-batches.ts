import { requiredValue } from '../../required-value.js';
import type {
  ColumnExclusions,
  ExcludedRows,
  IntegerSelection,
  RowBatchColumns,
  SelectableBatchColumns,
} from '../../rows/batches.js';
import type {
  BufferedColumn,
  ColumnBatchBuffer,
  NativeColumnBatch,
} from './batch-buffer.js';
import type { ColumnSelection } from '../column-selection.js';

type BatchSelection = (
  targets: readonly unknown[][],
  count: number,
  excluded?: Uint8Array,
  maxMatches?: number,
) => number | undefined;

const cancellationCheckInterval = 1024;

export function bindBatchSelection(
  source: RowBatchColumns,
  selection: ColumnSelection,
): BatchSelection | undefined {
  const { integers, strings } = selection;
  const selectIntegers = source.selectIntegers;
  if (integers && selectIntegers) {
    return (targets, count, excluded, limit) =>
      selectIntegers(integers, targets, count, excluded, limit);
  }
  const selectStrings = source.selectStrings;
  if (strings && selectStrings) {
    return (targets, count, excluded, limit) =>
      selectStrings(strings, targets, count, excluded, limit);
  }
}

interface ColumnBatchInput {
  buffer: ColumnBatchBuffer;
  source: RowBatchColumns;
  layout: readonly BufferedColumn[];
  order: readonly BufferedColumn[];
  exclusions: ColumnExclusions | undefined;
  signal: AbortSignal | undefined;
  useNativeColumns: boolean | undefined;
}

function* selectedRows(
  { buffer, source, layout, order, signal }: ColumnBatchInput,
  selection: ColumnSelection,
  input: unknown[],
  targets: unknown[][],
  count: number,
  mask: Uint8Array | undefined,
): Generator<NativeColumnBatch, unknown[][], unknown> {
  const readSelected = source.readSelectedRow;
  const staged = !mask && selection.stages;
  for (let row = 0; row < count; row++) {
    if (row % cancellationCheckInterval === 0) {
      signal?.throwIfAborted();
    }
    if (staged && readSelected) {
      if (!readSelected.call(source, input, staged)) {
        continue;
      }
      selection.appendProjection(input, targets);
    } else {
      source.readRow(input);
      if (mask?.[row] || !selection.append(input, targets)) {
        continue;
      }
    }
    if (++buffer.rowCount === buffer.capacity) {
      signal?.throwIfAborted();
      yield buffer.flush(layout);
      signal?.throwIfAborted();
      if (!buffer.remaining) {
        return targets;
      }
      targets = order.map((column) => column.values);
    }
  }
  signal?.throwIfAborted();
  return targets;
}

type TakeSortedInt32 = NonNullable<SelectableBatchColumns['takeSortedInt32']>;

function takeSortedWindow(
  { buffer, source, signal }: ColumnBatchInput,
  sorted: TakeSortedInt32,
  integers: IntegerSelection,
  inspected: number,
) {
  signal?.throwIfAborted();
  return sorted.call(
    source,
    integers,
    inspected,
    buffer.capacity - buffer.rowCount,
    buffer.rowCount === 0 ? buffer.capacity : undefined,
  );
}

function selectedWindowSize(
  sorted: TakeSortedInt32 | undefined,
  selectBatch: BatchSelection | undefined,
  finalLimit: number | undefined,
  slots: number,
  rows: number,
): number {
  const window = sorted ? 8192 : 4096;
  const limit = sorted || (selectBatch && finalLimit === undefined)
    ? slots
    : window;
  return Math.min(limit, window, rows);
}

function selectWindow(
  selectBatch: BatchSelection | undefined,
  signal: AbortSignal | undefined,
  targets: readonly unknown[][],
  count: number,
  mask: Uint8Array | undefined,
  finalLimit: number | undefined,
): number | undefined {
  if (selectBatch) {
    signal?.throwIfAborted();
    return selectBatch(targets, count, mask, finalLimit);
  }
}

export function* selectedColumnBatches(
  batch: ColumnBatchInput,
  selection: ColumnSelection,
): Generator<NativeColumnBatch, void, unknown> {
  const { buffer, source, layout, order, exclusions, signal } = batch;
  const input = new Array<unknown>(source.names.length);
  let targets = order.map((column) => column.values);
  let selectBatch = bindBatchSelection(source, selection);
  for (let offset = 0; offset < source.rowCount;) {
    // The final output batch can skip source rows after reaching the limit.
    const slots = buffer.capacity - buffer.rowCount;
    const finalLimit = buffer.remaining === buffer.capacity ? slots : undefined;
    const integers = selection.integers;
    const sorted = batch.useNativeColumns && integers && 'lower' in integers
      ? source.takeSortedInt32
      : undefined;
    const count = selectedWindowSize(
      sorted, selectBatch, finalLimit, slots,
      source.rowCount - offset,
    );
    const mask = exclusions?.(offset, count)?.mask;
    const native = sorted && integers && !mask
      ? takeSortedWindow(
          batch,
          sorted,
          integers,
          exclusions ? count : source.rowCount - offset,
        )
      : undefined;
    if (native) {
      offset += native.consumed;
      const matched = native.columns[0]?.length ?? 0;
      if (matched === 0) {
        continue;
      }
      const ready = buffer.appendNativeBatch(
        layout,
        order,
        native.columns,
        matched,
      );
      if (ready) {
        yield ready;
      }
      if (!buffer.remaining) {
        return;
      }
      targets = order.map((column) => column.values);
      continue;
    }
    const selected = selectWindow(
      selectBatch, signal, targets, count, mask, finalLimit,
    );
    if (selected !== undefined) {
      offset += count;
      buffer.rowCount += selected;
      if (buffer.rowCount !== buffer.capacity) {
        continue;
      }
      yield buffer.flush(layout);
      if (!buffer.remaining) {
        return;
      }
      targets = order.map((column) => column.values);
      continue;
    }
    selectBatch = undefined;
    targets = yield* selectedRows(
      batch, selection, input, targets, count, mask,
    );
    if (!buffer.remaining) {
      return;
    }
    offset += count;
  }
}

function appendColumnWindow(
  { buffer, source, order }: ColumnBatchInput,
  count: number,
  excluded: ExcludedRows | undefined,
): void {
  if (!buffer.rowCount && !excluded && source.takeColumns) {
    const columns = source.takeColumns(count);
    for (const [index, column] of order.entries()) {
      column.values = requiredValue(
        columns[index],
        "appendColumnWindow columns column",
      );
    }
    return;
  }
  source.appendTo(
    order.map((column) => column.values),
    count,
    excluded?.mask,
  );
}

export function* unfilteredColumnBatches(
  batch: ColumnBatchInput,
): Generator<NativeColumnBatch, void, unknown> {
  const { buffer, source, layout, order, exclusions, signal } = batch;
  for (let offset = 0; offset < source.rowCount;) {
    signal?.throwIfAborted();
    let count = Math.min(
      buffer.capacity - buffer.rowCount,
      source.rowCount - offset,
    );
    if (exclusions) {
      count = Math.min(
        count,
        batch.useNativeColumns && source.nativeFragments ? 8192 : 4096,
      );
    }
    const excluded = exclusions?.(offset, count);
    const visible = count - (excluded?.count ?? 0);
    const buffered = buffer.rowCount !== 0 || visible !== buffer.capacity;
    const native =
      batch.useNativeColumns &&
      visible > 0 &&
      (!buffered || source.nativeFragments)
        ? source.takeNativeColumns?.(count, buffered, excluded)
        : undefined;
    offset += count;
    if (native) {
      const ready = buffer.appendNativeBatch(layout, order, native, visible);
      if (ready) {
        yield ready;
      }
      if (!buffer.remaining) {
        return;
      }
      continue;
    }
    appendColumnWindow(batch, count, excluded);
    buffer.rowCount += visible;
    if (buffer.rowCount === buffer.capacity) {
      yield buffer.flush(layout);
      if (!buffer.remaining) {
        return;
      }
    }
  }
}
