import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import type {
  IntegerSelection,
  SelectableBatchColumns,
}
  from '../../../rows/batches.js';
import type { ColumnData as ParquetChunk } from '../../types.js';
import type { ParquetColumnCursor } from '../columns/batch-cursor.js';
import {
  canonicalParquetSpan, firstParquetPage, parquetPageAt,
} from '../columns/page-values.js';
import {
  collectIntegerPositions,
  sortedInt32Range,
  takeParquetInts,
} from '../columns/integers.js';
import { parquetInteger } from './integer-rows.js';

interface IntegerMatches {
  selected: number;
  endSelection: number;
  positions: number[] | undefined;
}

interface IntegerPageMatches {
  selected: number;
  endSelection: number;
  reachedLimit: boolean;
}

function nullableIntegerSpan(
  pages: readonly ParquetChunk[], page: number, start: number, end: number,
): boolean {
  for (let row = start; row < end; page++) {
    const chunk = pages[page];
    if (!chunk || chunk.rowStart > row || chunk.rowEnd <= row) {
      return false;
    }
    if (!chunk.packedInt32 && !canonicalParquetSpan(
      'int', pages, row, Math.min(end, chunk.rowEnd), page, 'nullable', true,
    )) {
      return false;
    }
    row = chunk.rowEnd;
  }
  return true;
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
    const index = requiredValue(
      outputs[output],
      "appendSelectedColumns outputs field",
    );
    const write = append[index];
    if (write) {
      write(target, start, end, mask);
    } else {
      const read = requiredValue(
        cursor.pointReaders()[index],
        "appendSelectedColumns pointReaders() reader",
      );
      for (let row = start; row < end; row++) {
        if (!mask?.[row - start]) {
          target.push(read(row));
        }
      }
    }
  }
}

function selectPointMatches(
  cursor: ParquetColumnCursor,
  selection: IntegerSelection,
  targets: readonly unknown[][],
  pages: readonly ParquetChunk[],
  start: number,
  end: number,
  points: readonly [number, number],
  excluded: Uint8Array | undefined,
  maxMatches: number,
): number {
  const positions: number[] | undefined = targets.length ? [] : undefined;
  const matched = Math.min(
    maxMatches,
    collectIntegerPositions(
      pages, start, end, points, positions, excluded,
    ),
  );
  cursor.appendPoints(selection.outputs, targets, positions, matched);
  cursor.next = end;
  return matched;
}

function int32ValueValid(
  validity: Uint8Array | undefined,
  index: number,
): boolean {
  return !validity ||
    ((requiredValue(
      validity[index >>> 3],
      "int32ValueValid validity element",
    ) & (1 << (index & 7))) !== 0);
}

function findInt32PageMatches(
  values: Int32Array,
  validity: Uint8Array | undefined,
  rowStart: number,
  start: number,
  stop: number,
  lower: number,
  upper: number,
  positions: number[] | undefined,
  maxMatches: number,
): IntegerPageMatches {
  let selected = 0;
  for (let row = start; row < stop; row++) {
    const index = row - rowStart;
    if (
      !int32ValueValid(validity, index) ||
      requiredValue(
        values[index],
        "findInt32PageMatches values element",
      ) < lower ||
      requiredValue(
        values[index],
        "findInt32PageMatches values element",
      ) >= upper
    ) {
      continue;
    }
    positions?.push(row);
    if (++selected === maxMatches) {
      return { selected, endSelection: row + 1, reachedLimit: true };
    }
  }
  return { selected, endSelection: stop, reachedLimit: false };
}

function integerValueMatches(
  value: number | bigint,
  members: Pick<ReadonlySet<number | bigint>, 'has'> | undefined,
  negated: boolean,
  lower: number,
  upper: number,
): boolean {
  return members
    ? members.has(value) !== negated
    : value >= lower && value < upper;
}

function findValuePageMatches(
  chunk: ParquetChunk,
  rangeStart: number,
  start: number,
  stop: number,
  members: Pick<ReadonlySet<number | bigint>, 'has'> | undefined,
  negated: boolean,
  lower: number,
  upper: number,
  excluded: Uint8Array | undefined,
  nullable: boolean,
  positions: number[] | undefined,
  maxMatches: number,
): IntegerPageMatches {
  const { rowStart } = chunk;
  const packed = nullable ? chunk.packedInt32 : undefined;
  const values = packed?.intValues ?? chunk.columnData;
  const validity = packed?.nullBitmap;
  let selected = 0;
  for (let row = start; row < stop; row++) {
    const offset = row - rangeStart;
    const index = row - rowStart;
    const raw = values[index];
    const isNull = validity
      ? !int32ValueValid(validity, index)
      : nullable && raw === null;
    const value = isNull ? NaN : parquetInteger(raw);
    if (
      excluded?.[offset] ||
      !integerValueMatches(value, members, negated, lower, upper)
    ) {
      continue;
    }
    positions?.push(row);
    if (++selected === maxMatches) {
      return { selected, endSelection: row + 1, reachedLimit: true };
    }
  }
  return { selected, endSelection: stop, reachedLimit: false };
}

function findIntegerMatches(
  pages: readonly ParquetChunk[],
  firstPage: number,
  selection: IntegerSelection,
  start: number,
  end: number,
  maxMatches: number,
  excluded: Uint8Array | undefined,
  collectPositions: boolean,
  nullable: boolean,
): IntegerMatches {
  const members = 'members' in selection ? selection.members : undefined;
  const negated = 'negated' in selection && selection.negated;
  const lower = 'lower' in selection ? selection.lower : 0;
  const upper = 'upper' in selection ? selection.upper : 0;
  const positions: number[] | undefined = collectPositions ? [] : undefined;
  let selected = 0;
  let page = firstPage;
  for (let row = start; row < end;) {
    const chunk = parquetPageAt(pages, page++);
    const { rowStart, rowEnd } = chunk;
    const packed = nullable ? chunk.packedInt32 : undefined;
    const values = packed?.intValues ?? chunk.columnData;
    const stop = Math.min(rowEnd, end);
    const remaining = maxMatches - selected;
    const found = !members && !excluded && values instanceof Int32Array
      ? findInt32PageMatches(
          values, packed?.nullBitmap, rowStart, row, stop, lower, upper,
          positions, remaining,
        )
      : findValuePageMatches(
          chunk, start, row, stop, members, negated, lower, upper, excluded,
          nullable, positions, remaining,
        );
    selected += found.selected;
    if (found.reachedLimit) {
      return {
        selected, endSelection: found.endSelection, positions,
      };
    }
    row = stop;
  }
  return { selected, endSelection: end, positions };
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
  const { pages } = source;
  const limit = next + count;
  const page = firstParquetPage(pages, next);
  const nullable = !source.field.required;
  const nullableInt32 = source.field.type === 'int' && nullable;
  if (nullableInt32
    ? !nullableIntegerSpan(pages, page, next, limit)
    : !cursor.columnAppenders()[selection.index]) {
    return;
  }
  const negated = 'negated' in selection && selection.negated;
  const points =
    !negated && 'points' in selection
      ? selection.points
      : undefined;
  if (points && !nullable) {
    return selectPointMatches(
      cursor, selection, targets, pages, next, limit, points, excluded,
      maxMatches,
    );
  }
  const contiguous =
    !excluded && range && !nullable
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
      positions: undefined,
    };
  } else {
    matches = findIntegerMatches(
      pages, page, selection, next, limit, maxMatches, excluded,
      targets.length > 0, nullable,
    );
  }
  const { selected, endSelection, positions } = matches;
  if (selected > 0) {
    if (contiguous) {
      appendSelectedColumns(
        cursor, selection.outputs, targets, contiguous[0], endSelection,
        undefined,
      );
    } else {
      cursor.appendPoints(selection.outputs, targets, positions, selected);
    }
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
