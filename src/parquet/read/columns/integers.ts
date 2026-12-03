import { requiredValue } from '../../../required-value.js';
import type { ColumnData as ParquetChunk } from '../../types.js';
import { lowerBound } from '../../../values/binary-search.js';
import { IcebergError } from '../../../errors.js';
import type {
  RowBatchColumns,
  ExcludedRows,
  NativeColumnPart,
  NullableInt32Slice,
} from '../../../rows/batches.js';
import { isMarkedAsUntransferable } from 'node:worker_threads';
import { validBitmap, copyNullBits } from '../../../rows/validity-bitmap.js';
import {
  firstParquetPage,
  parquetPageAt,
  canonicalParquetSpan,
} from './page-values.js';

const minimumSparseIntegerRangeRows = 1_024;
const minimumSortedIntegerPageValues = 1_024;

// Decoded Parquet integer pages stay private to the scan and its cache.
const ascendingParquetInts = new WeakMap<Int32Array, boolean>();
// One sparse result per decoded page. The result expires with the page's
// values.
const sparseIntegerPages = new WeakMap<
  Int32Array,
  { a: number; b: number; positions: readonly number[] | undefined }
>();

function sparseIntegerPage(
  values: Int32Array,
  first: number,
  second: number,
): readonly number[] | undefined {
  const a = Math.min(first, second);
  const b = Math.max(first, second);
  const known = sparseIntegerPages.get(values);
  if (known?.a === a && known.b === b) {
    return known.positions;
  }
  const capacity = Math.min(256, values.length >>> 3);
  let positions: number[] | undefined = [];
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (value !== a && value !== b) {
      continue;
    }
    if (positions.length >= capacity) {
      positions = undefined;
      break;
    }
    positions.push(index);
  }
  sparseIntegerPages.set(values, { a, b, positions });
  return positions;
}

function appendSparsePositions(
  candidates: readonly number[],
  row: number,
  stop: number,
  rowStart: number,
  start: number,
  positions: number[] | undefined,
  excluded: Uint8Array | undefined,
): number {
  const firstRow = row - rowStart;
  let matched = 0;
  let index = lowerBound(
    candidates.length,
    (at) => requiredValue(
      candidates[at],
      "appendSparsePositions candidates element",
    ) - firstRow,
  );
  for (; index < candidates.length; index++) {
    const candidate = requiredValue(
      candidates[index],
      "appendSparsePositions candidates element",
    ) + rowStart;
    if (candidate >= stop) {
      break;
    }
    if (!excluded?.[candidate - start]) {
      positions?.push(candidate);
      matched++;
    }
  }
  return matched;
}

export function collectIntegerPositions(
  pages: readonly ParquetChunk[],
  start: number,
  end: number,
  points: readonly [number, number],
  positions: number[] | undefined,
  excluded: Uint8Array | undefined,
): number {
  const [first, second] = points;
  let matched = 0;
  let page = firstParquetPage(pages, start);
  for (let row = start; row < end;) {
    const { columnData, rowStart, rowEnd } = parquetPageAt(pages, page++);
    const stop = Math.min(rowEnd, end);
    if (
      end - start >= minimumSparseIntegerRangeRows &&
      columnData instanceof Int32Array &&
      columnData.length >= 256 &&
      columnData.length <= 32_768
    ) {
      const candidates = sparseIntegerPage(columnData, first, second);
      if (candidates) {
        matched += appendSparsePositions(
          candidates, row, stop, rowStart, start, positions, excluded,
        );
        row = stop;
        continue;
      }
    }
    for (; row < stop; row++) {
      const value = columnData[row - rowStart];
      if ((value === first || value === second) && !excluded?.[row - start]) {
        positions?.push(row);
        matched++;
      }
    }
  }
  return matched;
}

function orderedInt32Page(values: Int32Array): boolean {
  const cached = ascendingParquetInts.get(values);
  if (cached !== undefined) {
    return cached;
  }
  let previous = -Infinity;
  for (let index = 0; index < values.length; index++) {
    const value = requiredValue(
      values[index],
      "orderedInt32Page values element",
    );
    if (value < previous) {
      ascendingParquetInts.set(values, false);
      return false;
    }
    previous = value;
  }
  ascendingParquetInts.set(values, true);
  return true;
}

export function sortedInt32Range(
  page: ParquetChunk,
  start: number,
  end: number,
  lower: number,
  upper: number,
): readonly [number, number] | undefined {
  const { columnData, rowStart, rowEnd } = page;
  if (
    !(columnData instanceof Int32Array) ||
    columnData.length < minimumSortedIntegerPageValues ||
    rowStart > start ||
    rowEnd < end ||
    !orderedInt32Page(columnData)
  ) {
    return;
  }
  const offset = start - rowStart;
  const count = end - start;
  const first = lowerBound(
    count,
    (index) => requiredValue(
      columnData[offset + index],
      "sortedInt32Range columnData byte",
    ) - lower,
  );
  const last = lowerBound(
    count - first,
    (index) => requiredValue(
      columnData[offset + first + index],
      "sortedInt32Range columnData byte",
    ) - upper,
  );
  return [start + first, start + first + last];
}

export function takeParquetInts(
  pages: readonly ParquetChunk[],
  start: number,
  end: number,
  buffered: boolean,
): Int32Array | undefined {
  let index = firstParquetPage(pages, start);
  const first = parquetPageAt(pages, index);
  if (first.packedInt32) {
    return;
  }
  if (
    first.columnData instanceof Int32Array &&
    first.rowStart <= start &&
    first.rowEnd >= end &&
    first.columnData.length === first.rowEnd - first.rowStart
  ) {
    const window = first.columnData.subarray(
      start - first.rowStart,
      end - first.rowStart,
    );
    return buffered ? window : new Int32Array(window);
  }
  if (!canonicalParquetSpan('int', pages, start, end, index)) {
    return;
  }
  // The checked span covers every output value.
  const values = new Int32Array(end - start);
  for (let row = start; row < end;) {
    const { columnData, rowStart, rowEnd } = parquetPageAt(pages, index++);
    if (!(columnData instanceof Int32Array)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Expected Parquet physical integers',
      );
    }
    const stop = Math.min(end, rowEnd);
    values.set(
      columnData.subarray(row - rowStart, stop - rowStart),
      row - start,
    );
    row = stop;
  }
  return values;
}

export class ParquetIntColumns implements RowBatchColumns {
  readonly nativeFragments = true;
  private next = 0;

  constructor(
    readonly names: readonly string[],
    readonly rowCount: number,
    readonly directInts: readonly Int32Array[],
    private readonly claimOwnership?: () => boolean,
  ) {}

  takeOwnedInts(count: number): readonly Int32Array[] | undefined {
    if (!this.claimOwnership || this.next !== 0 || count !== this.rowCount) {
      return;
    }
    const buffers = new Set<ArrayBuffer>();
    for (const values of this.directInts) {
      const { buffer } = values;
      if (
        !(buffer instanceof ArrayBuffer) ||
        values.length !== count ||
        values.byteOffset !== 0 ||
        values.byteLength !== buffer.byteLength ||
        isMarkedAsUntransferable(buffer) ||
        buffers.has(buffer)
      ) {
        return;
      }
      buffers.add(buffer);
    }
    if (!this.claimOwnership()) {
      return;
    }
    this.next = count;
    return this.directInts;
  }

  takeNativeColumns(
    count: number,
    buffered: boolean,
    excluded?: ExcludedRows,
  ): NativeColumnPart[] {
    const start = this.next;
    this.next += count;
    return this.directInts.map((data) => {
      const values = data.subarray(start, start + count);
      if (excluded) {
        return {
          selectedInt32: values,
          mask: excluded.mask,
          length: count - excluded.count,
        };
      }
      return buffered ? values : new Int32Array(values);
    });
  }

  appendTo(
    targets: readonly unknown[][],
    count: number,
    excluded?: Uint8Array,
  ): void {
    for (const [index, data] of this.directInts.entries()) {
      const target = targets[index];
      if (!target) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Missing Parquet column output',
        );
      }
      for (let row = 0; row < count; row++) {
        if (!excluded?.[row]) {
          target.push(data[this.next + row]);
        }
      }
    }
    this.next += count;
  }

  readRow(target: unknown[]): void {
    for (const [index, data] of this.directInts.entries()) {
      target[index] = data[this.next];
    }
    this.next++;
  }
}

function nullableIntegerPageData(
  page: ParquetChunk,
): Int32Array | unknown[] | undefined {
  const { columnData, rowEnd, rowStart } = page;
  if (columnData.length !== rowEnd - rowStart) {
    return;
  }
  return columnData instanceof Int32Array || Array.isArray(columnData)
    ? columnData
    : undefined;
}

function nullableInt32(value: unknown): value is number | null {
  return value === null || (typeof value === 'number' && (value | 0) === value);
}

interface NullableIntAccumulator {
  intValues: Int32Array;
  length: number;
  start: number;
  mask: Uint8Array | undefined;
  destination: number;
  nullCount: number;
  nullBitmap: Uint8Array | undefined;
}

function appendNullableNull(output: NullableIntAccumulator): void {
  output.nullCount++;
  const bitmap = output.nullBitmap ?? validBitmap(output.length);
  const byte = output.destination >>> 3;
  bitmap[byte] = requiredValue(
    bitmap[byte],
    'nullable Parquet output bitmap byte',
  ) & ~(1 << (output.destination & 7));
  output.nullBitmap = bitmap;
}

function appendPackedNullableInts(
  output: NullableIntAccumulator,
  packed: NullableInt32Slice,
  rowStart: number,
  row: number,
  stop: number,
): void {
  const bitmap = packed.nullBitmap;
  if (!output.mask) {
    output.intValues.set(
      packed.intValues.subarray(row - rowStart, stop - rowStart),
      output.destination,
    );
    if (bitmap) {
      output.nullBitmap ??= validBitmap(output.length);
      output.nullCount += copyNullBits(
        bitmap,
        row - rowStart,
        stop - rowStart,
        output.nullBitmap,
        output.destination,
      );
    }
    output.destination += stop - row;
    return;
  }
  for (; row < stop; row++) {
    if (output.mask[row - output.start]) {
      continue;
    }
    const offset = row - rowStart;
    const present = !bitmap || ((requiredValue(
      bitmap[offset >>> 3],
      'packed nullable Parquet bitmap byte',
    ) & (1 << (offset & 7))) !== 0);
    if (!present) {
      appendNullableNull(output);
    } else {
      output.intValues[output.destination] = requiredValue(
        packed.intValues[offset],
        'packed nullable Parquet integer',
      );
    }
    output.destination++;
  }
}

export function takeNullableParquetInts(
  pages: readonly ParquetChunk[],
  start: number,
  end: number,
  buffered: boolean,
  excluded?: ExcludedRows,
): NullableInt32Slice | undefined {
  let index = firstParquetPage(pages, start);
  const length = end - start - (excluded?.count ?? 0);
  const first = pages[index];
  // Arrow copies buffered fragments when it assembles the batch.
  if (
    !excluded &&
    buffered &&
    first?.rowStart === start &&
    first.rowEnd === end &&
    first.packedInt32
  ) {
    return first.packedInt32;
  }
  const output: NullableIntAccumulator = {
    intValues: new Int32Array(length),
    length,
    start,
    mask: excluded?.mask,
    destination: 0,
    nullCount: 0,
    nullBitmap: undefined,
  };
  for (let row = start; row < end;) {
    const page = pages[index++];
    if (!page || page.rowStart > row || page.rowEnd <= row) {
      return;
    }
    const { rowStart, rowEnd, packedInt32 } = page;
    const stop = Math.min(end, rowEnd);
    if (packedInt32) {
      appendPackedNullableInts(output, packedInt32, rowStart, row, stop);
      row = stop;
      continue;
    }
    const columnData = nullableIntegerPageData(page);
    if (!columnData) {
      return;
    }
    if (!output.mask && columnData instanceof Int32Array) {
      output.intValues.set(
        columnData.subarray(row - rowStart, stop - rowStart),
        output.destination,
      );
      output.destination += stop - row;
      row = stop;
      continue;
    }
    for (; row < stop; row++) {
      const value = columnData[row - rowStart];
      if (!nullableInt32(value)) {
        return;
      }
      if (output.mask?.[row - start]) {
        continue;
      }
      if (value !== null) {
        output.intValues[output.destination] = value;
      } else {
        appendNullableNull(output);
      }
      output.destination++;
    }
  }
  return {
    length,
    intValues: output.intValues,
    nullCount: output.nullCount,
    ...(output.nullCount && output.nullBitmap && {
      nullBitmap: output.nullBitmap,
    }),
  };
}

export function directIntBatch(
  chunks: ReadonlyMap<string, ParquetChunk[]>,
  names: readonly string[],
  directIntNames: readonly string[],
  start: number,
  end: number,
  claimOwnership: (() => boolean) | undefined,
): ParquetIntColumns | undefined {
  const values: Int32Array[] = [];
  for (const name of directIntNames) {
    const page = chunks.get(name)?.[0];
    const data = page?.columnData;
    if (
      !page ||
      page.packedInt32 ||
      !(data instanceof Int32Array) ||
      page.rowStart > start ||
      page.rowEnd < end ||
      data.length !== page.rowEnd - page.rowStart
    ) {
      break;
    }
    values.push(
      page.rowStart === start && page.rowEnd === end
        ? data
        : data.subarray(start - page.rowStart, end - page.rowStart),
    );
  }
  if (values.length === directIntNames.length) {
    return new ParquetIntColumns(
      names,
      end - start,
      values,
      claimOwnership,
    );
  }
}
