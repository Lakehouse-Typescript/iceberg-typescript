import type { DecodedArray, ParquetType } from '../../types.js';
import { estimateValueSize } from '../encoding/dictionary.js';
import type { WriteLevels } from './nested-values.js';

export interface PageSpan {
  start: number;
  end: number;
  firstRow: number;
  rowCount: number;
  byteSize: number;
  nullCount: number;
}

function countNulls(values: DecodedArray, start: number, end: number): number {
  let nulls = 0;
  for (let row = start; row < end; row++) {
    if (values[row] == null) {
      nulls++;
    }
  }
  return nulls;
}

function splitBoundary(
  start: number,
  end: number,
  repetition: WriteLevels,
): number | undefined {
  const middle = start + Math.floor((end - start) / 2);
  if (!repetition.length) {
    return middle > start ? middle : undefined;
  }
  let left = middle;
  let right = middle + 1;
  while (left > start || right < end) {
    if (left > start && repetition[left] === 0) {
      return left;
    }
    if (right < end && repetition[right] === 0) {
      return right;
    }
    left--;
    right++;
  }
}

export function splitPageSpan(
  span: PageSpan,
  values: DecodedArray,
  type: ParquetType,
  width: number | undefined,
  repetition: WriteLevels,
  utf8Lengths: Int32Array | undefined,
): [PageSpan, PageSpan] | undefined {
  const { start, end, firstRow } = span;
  const boundary = splitBoundary(start, end, repetition);
  if (boundary === undefined) {
    return;
  }
  let byteSize = 0;
  let nullCount = 0;
  let rows = 0;
  for (let index = start; index < boundary; index++) {
    const length = utf8Lengths?.[index];
    const value = values[index];
    byteSize += length === undefined
      ? estimateValueSize(value, type, width)
      : Math.max(length, 0);
    if (length === -1 || (length === undefined && value == null)) {
      nullCount++;
    }
    if (!repetition.length || repetition[index] === 0) {
      rows++;
    }
  }
  return [
    { start, end: boundary, firstRow, rowCount: rows, byteSize, nullCount },
    {
      start: boundary,
      end,
      firstRow: firstRow + rows,
      rowCount: span.rowCount - rows,
      byteSize: span.byteSize - byteSize,
      nullCount: span.nullCount - nullCount,
    },
  ];
}

function* fixedPages(
  values: DecodedArray,
  bytesPerValue: number,
  bytesPerPage: number,
  rowsPerPage: number,
  required: boolean,
): Generator<PageSpan, void, unknown> {
  // The next value starts a new page when adding it would reach the byte limit.
  const count = Math.min(
    rowsPerPage,
    Math.max(1, Math.ceil(bytesPerPage / bytesPerValue) - 1),
  );
  for (let start = 0; start < values.length; start += count) {
    const end = Math.min(values.length, start + count);
    const nullCount = required ? 0 : countNulls(values, start, end);
    yield {
      start,
      end,
      firstRow: start,
      rowCount: end - start,
      byteSize: (end - start - nullCount) * bytesPerValue,
      nullCount,
    };
  }
}

export function* pages(
  values: DecodedArray,
  type: ParquetType,
  width: number | undefined,
  repetition: WriteLevels,
  bytesPerPage: number,
  rowsPerPage: number,
  utf8Lengths: Int32Array | undefined,
  required: boolean,
): Generator<PageSpan, void, unknown> {
  const bytesPerValue = utf8Lengths ? 0 : estimateValueSize(0, type, width);
  if (!repetition.length && !utf8Lengths) {
    const maxValues = Math.min(rowsPerPage, values.length);
    if (
      bytesPerValue > 0 &&
      (required || maxValues * bytesPerValue < bytesPerPage)
    ) {
      yield* fixedPages(
        values, bytesPerValue, bytesPerPage, rowsPerPage, required,
      );
      return;
    }
  }
  let start = 0;
  let firstRow = 0;
  let row = -1;
  let bytes = 0;
  let nullCount = 0;
  for (let i = 0; i < values.length; i++) {
    const length = utf8Lengths?.[i];
    const value = values[i];
    const missing =
      length === -1 || (length === undefined && value == null) ? 1 : 0;
    const size = missing ? 0 : length ??
      (bytesPerValue || estimateValueSize(value, type, width));
    bytes += size;
    nullCount += missing;
    if (repetition.length && repetition[i] !== 0) {
      continue;
    }
    row++;
    if (i === start || (row - firstRow < rowsPerPage && bytes < bytesPerPage)) {
      continue;
    }
    yield {
      start,
      end: i,
      firstRow,
      rowCount: row - firstRow,
      byteSize: bytes - size,
      nullCount: nullCount - missing,
    };
    start = i;
    firstRow = row;
    bytes = size;
    nullCount = missing;
  }
  if (start < values.length) {
    yield {
      start, end: values.length, firstRow,
      rowCount: row + 1 - firstRow, byteSize: bytes, nullCount,
    };
  }
}
