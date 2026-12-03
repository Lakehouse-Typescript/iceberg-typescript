import { IcebergError } from '../../../errors.js';
import type { PageLocation, PageRanges } from '../../page-index.js';
import { parquetSchema } from '../../schema.js';
import type { ColumnMetaData, FileMetaData } from '../../types.js';
import { planParquetNestedField } from '../values/nested.js';
import type { FlatParquetRange } from '../pages/index.js';
import { bytesPerKibibyte, bytesPerMebibyte } from '../../../units/bytes.js';

interface ByteRange {
  offset: number;
  end: number;
}

export interface ColumnRead extends FlatParquetRange {
  groupIndex: number;
}

export interface ReadRun<Range extends ByteRange> {
  start: number;
  end: number;
  ranges: Range[];
}

export interface PageRead extends ByteRange {
  rowStart: number;
  rowEnd: number;
}

export interface IndexedRead {
  column: ColumnRead;
  pages: PageRead[];
}

export interface FlatIndexedRead {
  columns: IndexedRead[];
  runs: ReadRun<PageRead>[];
}

interface NestedRead {
  shape: ReturnType<typeof planParquetNestedField>;
  columns: IndexedRead[];
  ranges: PageRanges;
}

export interface NestedReadPlan {
  fields: NestedRead[];
  runs: ReadRun<PageRead>[];
}

const maxRunBytes = 2 * bytesPerMebibyte;
const selectedGap = 8 * bytesPerKibibyte;

function chunkBytes(column: ColumnMetaData, limit: bigint): ByteRange {
  const offset = column.dictionary_page_offset || column.data_page_offset;
  const end = offset + column.total_compressed_size;
  if (offset < 4n || end < offset || end > limit) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet byte range');
  }
  return { offset: Number(offset), end: Number(end) };
}

function flatColumns(
  metadata: FileMetaData,
  names: readonly string[] | undefined,
  byteLength: number,
): ColumnRead[] | undefined {
  const [root, ...fields] = metadata.schema;
  if (
    !root ||
    root.num_children !== fields.length ||
    fields.some(
      (field) =>
        !field.type ||
        field.num_children ||
        field.repetition_type === 'REPEATED',
    )
  ) {
    return;
  }
  const elements = new Map(fields.map((field) => [field.name, field]));
  if (elements.size !== fields.length) {
    return;
  }
  const selected = names && new Set(names);
  const limit = BigInt(byteLength);
  const chunks: ColumnRead[] = [];
  let rowStart = 0;
  for (const [groupIndex, group] of metadata.row_groups.entries()) {
    const rowEnd = rowStart + Number(group.num_rows);
    if (!Number.isSafeInteger(rowEnd) || rowEnd < rowStart) {
      return;
    }
    if (rowEnd === rowStart) {
      continue;
    }
    for (const chunk of group.columns) {
      const column = chunk.meta_data;
      if (
        !column ||
        chunk.file_path ||
        chunk.encrypted_column_metadata ||
        column.path_in_schema.length !== 1
      ) {
        return;
      }
      const [name] = column.path_in_schema;
      if (name === undefined) {
        return;
      }
      if (selected && !selected.has(name)) {
        continue;
      }
      const element = elements.get(name);
      if (!element || element.type !== column.type) {
        return;
      }
      chunks.push({
        ...chunkBytes(column, limit),
        groupIndex,
        rowStart,
        rowEnd,
        column,
        element,
      });
    }
    rowStart = rowEnd;
  }
  return chunks;
}

function makeRuns<Range extends ByteRange>(
  ranges: Range[],
  gap: number,
): ReadRun<Range>[] {
  const runs: ReadRun<Range>[] = [];
  let end = 0;
  for (const range of ranges.sort((a, b) => a.offset - b.offset)) {
    if (range.offset < end) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Overlapping Parquet column ranges',
      );
    }
    end = range.end;
    const run = runs.at(-1);
    if (
      run &&
      range.offset - run.end <= gap &&
      range.end - run.start <= maxRunBytes
    ) {
      run.end = range.end;
      run.ranges.push(range);
    } else {
      runs.push({ start: range.offset, end: range.end, ranges: [range] });
    }
  }
  return runs;
}

export function planFlatParquetRead(
  metadata: FileMetaData,
  names: readonly string[] | undefined,
  byteLength: number,
): ReadRun<ColumnRead>[] | undefined {
  const columns = flatColumns(metadata, names, byteLength);
  if (columns) {
    return makeRuns(columns, selectedGap);
  }
}

function dictionaryRange(
  column: ColumnRead,
  first: PageLocation,
): PageRead[] | undefined {
  const { rowStart } = column;
  const pages: PageRead[] = [];
  const byteEnd = Number(first.offset);
  if (byteEnd < column.offset || byteEnd > column.end) {
    return;
  }
  if (byteEnd > column.offset) {
    pages.push({
      offset: column.offset,
      end: byteEnd,
      rowStart,
      rowEnd: rowStart,
    });
  }

  return pages;
}

function appendPage(
  pages: PageRead[],
  offset: number,
  end: number,
  rowStart: number,
  rowEnd: number,
): void {
  const previous = pages.at(-1);
  if (
    previous?.end === offset &&
    previous.rowEnd === rowStart &&
    previous.rowEnd > previous.rowStart
  ) {
    previous.end = end;
    previous.rowEnd = rowEnd;
  } else {
    pages.push({ offset, end, rowStart, rowEnd });
  }
}

function selectPages(
  column: ColumnRead,
  ranges: PageRanges,
  locations: readonly PageLocation[],
): PageRead[] | undefined {
  const { rowStart, rowEnd } = column;
  const first = locations[0];
  const [firstRange] = ranges;
  if (
    !first ||
    first.offset !== column.column.data_page_offset ||
    !firstRange ||
    first.first_row_index < 0n ||
    first.first_row_index > BigInt(firstRange[0])
  ) {
    return;
  }

  const pages = dictionaryRange(column, first);
  if (!pages) {
    return;
  }
  let byteEnd = Number(first.offset);
  let range = 0;
  for (const [index, location] of locations.entries()) {
    const offset = Number(location.offset);
    const end = offset + location.compressed_page_size;
    const next = locations[index + 1];
    const from = Number(location.first_row_index);
    const to = Number(
      next?.first_row_index ??
        location.endRow ??
        column.rowEnd - column.rowStart,
    );
    if (
      offset !== byteEnd ||
      end <= offset ||
      end > column.end ||
      from >= to ||
      to > rowEnd - rowStart ||
      (!next && end !== column.end)
    ) {
      return;
    }
    byteEnd = end;
    let selected = ranges[range];
    while (selected && selected[1] <= from) {
      selected = ranges[++range];
    }
    if (!selected || selected[0] >= to) {
      continue;
    }
    appendPage(pages, offset, end, rowStart + from, rowStart + to);
  }
  return pages;
}

export function planFlatIndexedParquetRead(
  metadata: FileMetaData,
  names: readonly string[] | undefined,
  byteLength: number,
  rangesByGroup: readonly PageRanges[],
  locationsByGroup: readonly Readonly<
    Record<string, readonly PageLocation[]>
  >[],
): FlatIndexedRead | undefined {
  const flat = flatColumns(metadata, names, byteLength);
  if (!flat) {
    return;
  }
  const columns: IndexedRead[] = [];
  for (const column of flat) {
    const ranges = rangesByGroup[column.groupIndex];
    const path = JSON.stringify(column.column.path_in_schema);
    const locations = locationsByGroup[column.groupIndex]?.[path];
    if (!ranges) {
      return;
    }
    if (!ranges.length) {
      continue;
    }
    const pages = locations
      ? selectPages(column, ranges, locations)
      : [
          {
            offset: column.offset,
            end: column.end,
            rowStart: column.rowStart,
            rowEnd: column.rowEnd,
          },
        ];
    if (!pages) {
      return;
    }
    columns.push({ column, pages });
  }
  return {
    columns,
    runs: makeRuns(
      columns.flatMap((column) => column.pages),
      0,
    ),
  };
}

export function planNestedParquetRead(
  metadata: FileMetaData,
  names: readonly string[] | undefined,
  byteLength: number,
  rangesByGroup?: readonly PageRanges[],
  locationsByGroup?: readonly Readonly<
    Record<string, readonly PageLocation[]>
  >[],
): NestedReadPlan | undefined {
  const selected = names && new Set(names);
  const shapes = parquetSchema(metadata)
    .children.filter((child) => !selected || selected.has(child.element.name))
    .map(planParquetNestedField);
  if (!shapes.some(({ root }) => root.children.length || root.repetition)) {
    return;
  }
  const limit = BigInt(byteLength);
  const fields: NestedRead[] = [];
  let rowStart = 0;
  for (const [groupIndex, group] of metadata.row_groups.entries()) {
    const rowCount = Number(group.num_rows);
    const rowEnd = rowStart + rowCount;
    if (!Number.isSafeInteger(rowEnd) || rowEnd < rowStart) {
      return;
    }
    if (!rowCount) {
      continue;
    }
    const windows = rangesByGroup?.[groupIndex] ?? [[0, rowCount]];
    const ranges: PageRanges = windows.map(([from, to]) => [
      rowStart + from,
      rowStart + to,
    ]);
    const chunks = new Map<string, ColumnMetaData>();
    for (const chunk of group.columns) {
      const column = chunk.meta_data;
      if (!column || chunk.file_path || chunk.encrypted_column_metadata) {
        return;
      }
      const key = JSON.stringify(column.path_in_schema);
      if (chunks.has(key)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Duplicate Parquet column chunk',
        );
      }
      chunks.set(key, column);
    }
    for (const shape of shapes) {
      const columns: IndexedRead[] = [];
      for (const { path, element } of shape.leaves) {
        const column = chunks.get(JSON.stringify(path));
        if (!column || element.type !== column.type) {
          return;
        }
        const read = {
          ...chunkBytes(column, limit),
          groupIndex,
          rowStart,
          rowEnd,
          column,
          element,
        };
        const locations =
          locationsByGroup?.[groupIndex]?.[JSON.stringify(path)];
        const pages =
          locations && ranges.length
            ? selectPages(read, windows, locations)
            : [read];
        if (!pages) {
          return;
        }
        columns.push({ column: read, pages });
      }
      if (ranges.length) {
        fields.push({ shape, columns, ranges });
      }
    }
    rowStart = rowEnd;
  }
  const runs = makeRuns(
    fields.flatMap((field) => field.columns.flatMap((column) => column.pages)),
    rangesByGroup ? 0 : selectedGap,
  );
  return { fields, runs };
}
