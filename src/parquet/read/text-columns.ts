import type { ColumnData as ParquetChunk } from '../types.js';
import type {
  Utf8ColumnSlice,
  Utf8ListSlice,
  Utf8ListSpan,
  ExcludedRows,
  StringSelection,
} from '../../rows/batches.js';
import type { Utf8Span } from '../../rows/packed-utf8.js';
import type { Field } from '../../metadata/index.js';
import {
  firstParquetPage,
  canonicalParquetSpan,
} from './column-page-values.js';
import type { ParquetReadColumn } from './row-materialization.js';

export function copyParquetUtf8(
  pages: readonly ParquetChunk[],
  start: number,
  end: number,
  required: boolean,
): Utf8ColumnSlice | undefined {
  let index = firstParquetPage(pages, start);
  const spans: Utf8Span[] = [];
  for (let position = start; position < end;) {
    const page = pages[index++];
    const packed = page?.packedUtf8;
    if (
      !page ||
      !packed ||
      page.rowStart > position ||
      page.rowEnd <= position ||
      (required && packed.nullCount)
    ) {
      return;
    }
    const stop = Math.min(end, page.rowEnd);
    spans.push({
      packed,
      start: position - page.rowStart,
      end: stop - page.rowStart,
    });
    position = stop;
  }
  return { length: end - start, spans };
}

export function copyParquetUtf8List(
  field: Field,
  pages: readonly ParquetChunk[],
  start: number,
  end: number,
): Utf8ListSlice | undefined {
  const type = field.type;
  if (
    typeof type === 'string' ||
    type.type !== 'list' ||
    type.element !== 'string'
  ) {
    return;
  }
  let index = firstParquetPage(pages, start);
  const lists: Utf8ListSpan[] = [];
  for (let row = start; row < end;) {
    const page = pages[index++];
    const list = page?.packedUtf8List;
    if (
      !page ||
      !list ||
      page.rowStart > row ||
      page.rowEnd <= row ||
      list.elementId !== type['element-id'] ||
      (field.required && list.nullCount) ||
      (type['element-required'] && list.elements.nullCount)
    ) {
      return;
    }
    const stop = Math.min(page.rowEnd, end);
    lists.push({
      packed: list,
      start: row - page.rowStart,
      end: stop - page.rowStart,
    });
    row = stop;
  }
  return { length: end - start, lists };
}

export function visibleUtf8(
  slice: Utf8ColumnSlice,
  { count, mask }: ExcludedRows,
): Utf8ColumnSlice {
  const spans: Utf8Span[] = [];
  let offset = 0;
  for (const { packed, start, end } of slice.spans) {
    const base = offset - start;
    for (let row = start; row < end;) {
      if (mask[base + row]) {
        row++;
        continue;
      }
      const first = row++;
      while (row < end && !mask[base + row]) {
        row++;
      }
      spans.push({ packed, start: first, end: row });
    }
    offset += end - start;
  }
  return { length: slice.length - count, spans };
}

const sparseStringPages = new WeakMap<
  unknown[],
  { key: string; positions: readonly number[] | undefined }
>();

export function sparseStringPage(
  values: unknown[],
  selection: StringSelection,
): readonly number[] | undefined {
  const saved = sparseStringPages.get(values);
  if (saved?.key === selection.key) {
    return saved.positions;
  }
  const positions: number[] = [];
  const capacity = Math.min(512, values.length >>> 3);
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (typeof value !== 'string' || !selection.members.has(value)) {
      continue;
    }
    if (positions.length === capacity) {
      sparseStringPages.set(values, {
        key: selection.key,
        positions: undefined,
      });
      return;
    }
    positions.push(index);
  }
  sparseStringPages.set(values, { key: selection.key, positions });
  return positions;
}

export function checkedTextSelectionColumn(
  { field, pages, firstPage }: ParquetReadColumn,
  start: number,
  end: number,
): boolean {
  if (!pages) {
    return false;
  }
  if (field.type === 'int') {
    return canonicalParquetSpan(field.type, pages, start, end, firstPage);
  }
  if (field.type !== 'string') {
    return false;
  }

  for (let row = start, index = firstPage; row < end;) {
    const page = pages[index++];
    if (
      !page?.utf8 ||
      page.rowStart > row ||
      page.rowEnd <= row ||
      (field.required && !page.decodedStrings) ||
      !Array.isArray(page.columnData) ||
      page.columnData.length !== page.rowEnd - page.rowStart
    ) {
      return false;
    }
    row = page.rowEnd;
  }
  return true;
}
