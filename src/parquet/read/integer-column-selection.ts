import { IcebergError } from '../../errors.js';
import type { IntegerSelection, SelectableBatchColumns }
  from '../../rows/batches.js';
import type { ColumnData as ParquetChunk } from '../types.js';
import type { ParquetColumnCursor } from './column-batch-cursor.js';
import { firstParquetPage, parquetPageAt } from './column-page-values.js';
import {
  collectIntegerPositions,
  sortedInt32Range,
  takeParquetInts,
} from './integer-columns.js';
import { parquetInteger } from './integer-row-selection.js';

interface IntegerMatches {
  selected: number;
  endSelection: number;
  mask: Uint8Array | undefined;
}

function appendSelectedColumns(
  cursor: ParquetColumnCursor,
  outputs: readonly number[],
  targets: readonly unknown[][],
  start: number,
  end: number,
  mask: Uint8Array | undefined,
): void {
  const append = cursor.columnAppenders();
  for (const [output, target] of targets.entries()) {
    const index = outputs[output];
    if (index === undefined) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        `Missing Parquet result column ${output}`,
      );
    }
    const write = append[index];
    if (write) {
      write(target, start, end, mask);
    } else {
      const read = cursor.pointReaders()[index];
      if (!read) {
        throw new IcebergError(
          'INTERNAL_ERROR', `Missing Parquet result column ${index}`,
        );
      }
      for (let row = start; row < end; row++) {
        if (!mask?.[row - start]) {
          target.push(read(row));
        }
      }
    }
  }
}

function findIntegerMatches(
  pages: readonly ParquetChunk[],
  firstPage: number,
  selection: IntegerSelection,
  start: number,
  end: number,
  maxMatches: number,
  excluded: Uint8Array | undefined,
  collectMask: boolean,
): IntegerMatches {
  const members = 'members' in selection ? selection.members : undefined;
  const negated = 'negated' in selection && selection.negated;
  const lower = 'lower' in selection ? selection.lower : 0;
  const upper = 'upper' in selection ? selection.upper : 0;
  let mask = collectMask ? excluded?.slice() : undefined;
  let selected = 0;
  let page = firstPage;
  for (let row = start; row < end;) {
    const { columnData, rowStart, rowEnd } = parquetPageAt(pages, page++);
    const stop = Math.min(rowEnd, end);
    for (; row < stop; row++) {
      const offset = row - start;
      const value = parquetInteger(columnData[row - rowStart]);
      if (
        !excluded?.[offset] &&
        (members
          ? members.has(value) !== negated
          : value >= lower && value < upper)
      ) {
        if (++selected === maxMatches) {
          return { selected, endSelection: row + 1, mask };
        }
        continue;
      }
      if (collectMask) {
        (mask ??= new Uint8Array(end - start))[offset] = 1;
      }
    }
  }
  return { selected, endSelection: end, mask };
}

export function selectParquetIntegers(
  cursor: ParquetColumnCursor,
  selection: IntegerSelection,
  targets: readonly unknown[][],
  count: number,
  excluded: Uint8Array | undefined,
  maxMatches: number,
): number | undefined {
  const { columns, next } = cursor;
  const source = columns[selection.index];
  const members =
    'members' in selection ? selection.members : undefined;
  const range = 'lower' in selection;
  if (
    !source?.pages ||
    (source.field.type !== 'int' &&
      !((range && source.field.type === 'date') ||
        (members && source.field.type === 'long')))
  ) {
    return;
  }
  if (!cursor.columnAppenders()[selection.index]) {
    return;
  }
  const { pages } = source;
  const negated = 'negated' in selection && selection.negated;
  const limit = next + count;
  const points =
    !negated && 'points' in selection
      ? selection.points
      : undefined;
  if (points) {
    const positions: number[] | undefined = targets.length
      ? []
      : undefined;
    const matched = Math.min(
      maxMatches,
      collectIntegerPositions(
        pages,
        next,
        limit,
        points,
        positions,
        excluded,
      ),
    );
    cursor.appendPoints(selection.outputs, targets, positions, matched);
    cursor.next = limit;
    return matched;
  }
  const page = firstParquetPage(pages, next);
  const contiguous =
    !excluded && range
      ? sortedInt32Range(
          parquetPageAt(pages, page),
          next,
          limit,
          selection.lower,
          selection.upper,
        )
      : undefined;
  let matches: IntegerMatches;
  if (contiguous) {
    const endSelection = Math.min(contiguous[1], contiguous[0] + maxMatches);
    matches = {
      selected: endSelection - contiguous[0],
      endSelection,
      mask: undefined,
    };
  } else {
    matches = findIntegerMatches(
      pages, page, selection, next, limit, maxMatches, excluded,
      targets.length > 0,
    );
  }
  const { selected, endSelection, mask } = matches;
  if (selected > 0) {
    appendSelectedColumns(
      cursor, selection.outputs, targets,
      contiguous?.[0] ?? next, endSelection, mask,
    );
  }
  cursor.next = limit;
  return selected;
}

export function readSortedParquetInts(
  cursor: ParquetColumnCursor,
  packedInts: boolean,
  selection: IntegerSelection,
  count: number,
  maxMatches: number,
  ownLength: number | undefined,
): ReturnType<NonNullable<SelectableBatchColumns['takeSortedInt32']>> {
  const { columns, next } = cursor;
  const source = columns[selection.index];
  if (
    !('lower' in selection) ||
    !source?.pages ||
    !selection.outputs.length ||
    !packedInts ||
    columns.some(({ field }) => !field.required)
  ) {
    return;
  }
  const page = parquetPageAt(
    source.pages,
    firstParquetPage(source.pages, next),
  );
  const limit = Math.min(next + count, page.rowEnd);
  if (limit <= next) {
    return;
  }
  const range = sortedInt32Range(
    page,
    next,
    limit,
    selection.lower,
    selection.upper,
  );
  if (!range) {
    return;
  }
  const [from, endOfMatches] = range;
  const to = Math.min(endOfMatches, from + maxMatches);
  const length = to - from;
  const values: Int32Array[] = [];
  if (length) {
    for (const index of selection.outputs) {
      const pages = columns[index]?.pages;
      const slice =
        pages &&
        takeParquetInts(pages, from, to, ownLength !== length);
      if (!slice) {
        return;
      }
      values.push(slice);
    }
  }
  const stop = to < endOfMatches ? to : limit;
  const consumed = stop - next;
  cursor.next = stop;
  return { consumed, columns: values };
}

export function excludeParquetInts(
  cursor: ParquetColumnCursor,
  index: number,
  members: Parameters<NonNullable<SelectableBatchColumns['excludeInt32']>>[1],
): ReturnType<NonNullable<SelectableBatchColumns['excludeInt32']>> {
  const { columns, start } = cursor;
  const source = columns[index];
  const pages = source?.pages;
  if (
    !source?.field.required ||
    source.field.type !== 'int' ||
    !pages?.length ||
    !pages.every((page) => page.columnData instanceof Int32Array)
  ) {
    return;
  }
  return (offset, count) => {
    const from = start + offset;
    const to = from + count;
    let pageIndex = firstParquetPage(pages, from);
    let deleted = 0;
    let mask: Uint8Array | undefined;
    for (let row = from; row < to;) {
      const { columnData, rowStart, rowEnd } = parquetPageAt(
        pages,
        pageIndex++,
      );
      if (!(columnData instanceof Int32Array)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Expected physical integer column',
        );
      }
      for (const stop = Math.min(rowEnd, to); row < stop; row++) {
        const value = columnData[row - rowStart];
        if (value !== undefined && members.has(value)) {
          (mask ??= new Uint8Array(count))[row - from] = 1;
          deleted++;
        }
      }
    }
    if (mask) {
      return { mask, count: deleted };
    }
  };
}
