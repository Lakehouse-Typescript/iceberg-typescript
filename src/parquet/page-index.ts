import { IcebergError } from '../errors.js';
import type { ColumnChunk, RowGroup, PageLocation as WirePageLocation }
  from './types.js';
import type { ParquetColumnStatistics } from './layout.js';
import { lowerBound } from '../values/binary-search.js';
import { nullPrototypeRecord } from '../metadata/index.js';
import { coalesceParquetPageReads } from './read/file/ranges.js';
import type { ParquetByteRange } from './read/file/ranges.js';
import type { PredicateMetrics } from '../predicate/index.js';

import {
  columnPages, indexRange, localChunk, offsetIndex, readIndexes,
} from './page-index/reader.js';
import type { IndexRead, Page } from './page-index/reader.js';
import type { WireStruct } from './thrift.js';
import { bytesPerKibibyteBigInt } from '../units/bytes.js';

export type EncodedPageBounds = readonly [Uint8Array, Uint8Array];

export type PageIndexKind = 'column' | 'offset';

export interface ParquetIndexSource {
  footerOffset: number;
  read(start: number, end: number): Promise<Uint8Array> | Uint8Array;
  open?(bytes: Uint8Array, column: number, kind: PageIndexKind): Uint8Array;
  cached?: {
    get(start: number, end: number): WireStruct | undefined;
    remember(start: number, end: number, index: WireStruct): void;
  };
}

export interface PageLocation extends WirePageLocation {
  endRow?: bigint;
}

export type PageRanges = [number, number][];

export type ParquetPageField = {
  physicalType: NonNullable<ColumnChunk['meta_data']>['type'];
  floating: boolean;
  bounds(min: Uint8Array, max: Uint8Array): EncodedPageBounds | undefined;
} & (
  | {
      id: number;
    }
  | { path: string }
);

export type ParquetPagePredicate = (
  metrics: PredicateMetrics & {
    variantStats?: ReadonlyMap<string, ParquetColumnStatistics>;
  },
) => boolean;

export interface ParquetPageSelection {
  ranges: PageRanges;
  /** Keyed by the JSON-encoded physical column path segments. */
  locations: Record<string, PageLocation[]>;
  rowGroup: RowGroup;
  windows?: PageRanges;
  prefetch?: ParquetByteRange[];
}

export function parquetPageAt(
  pages: readonly PageLocation[],
  row: number,
): number {
  return (
    lowerBound(pages.length, (index) => {
      const page = pages[index];
      if (!page) {
        throw new IcebergError('CORRUPT_DATA', 'Missing Parquet page location');
      }
      return Number(page.first_row_index) <= row ? -1 : 0;
    }) - 1
  );
}

export function parquetPageWindows(
  ranges: PageRanges,
  layouts: readonly (readonly PageLocation[] | undefined)[],
): PageRanges {
  if (ranges.length < 2) {
    return ranges;
  }
  const indexed = layouts.filter((pages) => pages !== undefined);
  if (indexed.length !== layouts.length) {
    const [first] = ranges;
    const last = ranges.at(-1);
    if (!first || !last) {
      throw new IcebergError('CORRUPT_DATA', 'Missing Parquet page window');
    }
    return [[first[0], last[1]]];
  }
  const result: PageRanges = [];
  for (const [from, to] of ranges) {
    const prior = result.at(-1);
    if (
      prior &&
      indexed.some(
        (pages) =>
          parquetPageAt(pages, prior[1] - 1) === parquetPageAt(pages, from),
      )
    ) {
      prior[1] = to;
    } else {
      result.push([from, to]);
    }
  }
  return result;
}

function countInRange(
  value: bigint | undefined,
  page: Page,
  from: number,
  to: number,
): bigint | undefined {
  if ((page.start === from && page.end === to) || value === 0n) {
    return value;
  }
  if (value === BigInt(page.end - page.start)) {
    return BigInt(to - from);
  }
}

function matchingRanges(
  rows: number,
  columns: readonly { field: ParquetPageField; pages: Page[] }[],
  mightMatch: ParquetPagePredicate,
): PageRanges | undefined {
  const boundaries = new Set([0, rows]);
  for (const { pages } of columns) {
    for (const page of pages) {
      boundaries.add(page.end);
    }
  }
  const ends = [...boundaries].sort((a, b) => a - b);
  const cursors = columns.map((column) => ({ ...column, index: 0 }));
  const ranges: PageRanges = [];
  let from = 0;
  for (const to of ends) {
    if (to === from) {
      continue;
    }
    const recordCount = BigInt(to - from);
    const valueCounts = new Map<number, bigint>();
    const nullCounts = new Map<number, bigint>();
    const nanCounts = new Map<number, bigint>();
    const lowerBounds = new Map<number, Uint8Array>();
    const upperBounds = new Map<number, Uint8Array>();
    let variantStats: Map<string, ParquetColumnStatistics> | undefined;
    for (const column of cursors) {
      let page = column.pages[column.index];
      if (page?.end === from) {
        page = column.pages[++column.index];
      }
      if (!page || page.start > from || page.end < to) {
        return;
      }
      const nulls = countInRange(page.nulls, page, from, to);
      const nans = countInRange(page.nans, page, from, to);
      const { field } = column;
      if ('path' in field) {
        (variantStats ??= new Map()).set(field.path, {
          ...(nulls !== undefined && { nullCount: nulls }),
          ...(page.bounds && {
            minValue: page.bounds[0],
            maxValue: page.bounds[1],
          }),
          ...(nans !== undefined && { nanCount: nans }),
        });
        continue;
      }
      const { id } = field;
      valueCounts.set(id, recordCount);
      if (nulls !== undefined) {
        nullCounts.set(id, nulls);
      }
      if (nans !== undefined) {
        nanCounts.set(id, nans);
      }
      if (page.bounds) {
        lowerBounds.set(id, page.bounds[0]);
        upperBounds.set(id, page.bounds[1]);
      }
    }
    if (
      mightMatch({
        recordCount,
        valueCounts,
        nullCounts,
        nanCounts,
        lowerBounds,
        upperBounds,
        ...(variantStats && { variantStats }),
      })
    ) {
      const last = ranges.at(-1);
      if (last?.[1] === from) {
        last[1] = to;
      } else {
        ranges.push([from, to]);
      }
    }
    from = to;
  }
  return ranges;
}

function planIndexedFields(
  source: ParquetIndexSource,
  group: RowGroup,
  fields: ReadonlyMap<string, ParquetPageField>,
  rows: number,
  limit: bigint,
  selected: ReadonlySet<string> | undefined,
) {
  const indexedFields = new Set<number | string>();
  const projected: { column: number; chunk: ColumnChunk; parts: string[] }[] =
    [];
  const filters: {
    column: number;
    chunk: ColumnChunk;
    field: ParquetPageField;
    range: readonly [number, number];
    offsets: IndexRead<PageLocation[]>;
  }[] = [];
  for (const [column, chunk] of group.columns.entries()) {
    const parts = chunk.meta_data?.path_in_schema;
    if (!parts) {
      continue;
    }
    const path = JSON.stringify(parts);
    if (selected && !selected.has(path)) {
      continue;
    }
    projected.push({ column, chunk, parts });
    const field = fields.get(path);
    if (!field) {
      continue;
    }
    const key = 'id' in field ? field.id : field.path;
    if (indexedFields.has(key)) {
      return;
    }
    indexedFields.add(key);
    const meta = localChunk(chunk, source);
    const range = indexRange(
      chunk.column_index_offset,
      chunk.column_index_length,
      limit,
    );
    if (
      !range ||
      meta?.type !== field.physicalType ||
      meta.num_values !== BigInt(rows)
    ) {
      continue;
    }
    const offsets = offsetIndex(source, chunk, column, rows, limit);
    if (offsets) {
      filters.push({ column, chunk, field, range, offsets });
    }
  }
  return { projected, filters };
}

export async function selectParquetPages(
  source: ParquetIndexSource,
  group: RowGroup,
  fields: ReadonlyMap<string, ParquetPageField>,
  rows: number,
  mightMatch: ParquetPagePredicate,
  selected?: ReadonlySet<string>,
): Promise<ParquetPageSelection | undefined> {
  const limit = BigInt(source.footerOffset);
  const layouts = new Map<ColumnChunk, PageLocation[]>();
  const plan = planIndexedFields(source, group, fields, rows, limit, selected);
  if (!plan) {
    return;
  }
  const { projected, filters } = plan;
  if (!filters.length) {
    return;
  }
  const filterOffsets = await readIndexes(
    source,
    filters.map((filter) => filter.offsets),
  );
  const bounds = await readIndexes<{ field: ParquetPageField; pages: Page[] }>(
    source,
    filters.map(({ column, chunk, field, range }, filterIndex) => {
      const locations = filterOffsets[filterIndex];
      if (!locations) {
        return;
      }
      layouts.set(chunk, locations);
      if (locations.length < 2) {
        return;
      }
      return {
        range,
        column,
        kind: 'column',
        decode(index) {
          const pages = columnPages(index, field, rows, locations);
          return pages && { field, pages };
        },
      };
    }),
  );
  const indexes = bounds.filter((index) => index !== undefined);
  if (!indexes.length) {
    return;
  }
  const ranges = matchingRanges(rows, indexes, mightMatch);
  if (!ranges) {
    return;
  }
  const [first] = ranges;
  if (ranges.length === 1 && first?.[0] === 0 && first[1] === rows) {
    return;
  }
  const locations = nullPrototypeRecord<PageLocation[]>();
  if (ranges.length) {
    const offsets = await readIndexes(
      source,
      projected.map(({ column, chunk }) =>
        layouts.has(chunk)
          ? undefined
          : offsetIndex(source, chunk, column, rows, limit),
      ),
    );
    for (const [columnIndex, { chunk, parts }] of projected.entries()) {
      const pages = layouts.get(chunk) ?? offsets[columnIndex];
      if (pages) {
        locations[JSON.stringify(parts)] = pages;
      }
    }
  }
  // Use only the validated layouts when the decoder narrows this group.
  const columns = group.columns.map(
    ({
      offset_index_offset: _offset,
      offset_index_length: _length,
      ...chunk
    }) => chunk,
  );
  return { ranges, locations, rowGroup: { ...group, columns } };
}

export async function planParquetProjectionPages(
  source: ParquetIndexSource,
  group: RowGroup,
  selected: ReadonlySet<string>,
  ranges: PageRanges,
  rows: number,
): Promise<ParquetPageSelection | undefined> {
  if (
    ranges.some(
      ([start, end]) =>
        !Number.isSafeInteger(start) ||
        !Number.isSafeInteger(end) ||
        start < 0 ||
        start >= end ||
        end > rows,
    )
  ) {
    return;
  }
  const projected = group.columns.flatMap((chunk, ordinal) => {
    const meta = chunk.meta_data;
    return meta && selected.has(JSON.stringify(meta.path_in_schema))
      ? [{ chunk, ordinal, meta }]
      : [];
  });
  const footer = BigInt(source.footerOffset);
  const requests = projected.map(({ chunk, ordinal }) =>
    offsetIndex(source, chunk, ordinal, rows, footer),
  );
  if (!requests.length || requests.some((request) => request === undefined)) {
    return;
  }
  const indexes = await readIndexes(source, requests);
  if (!indexes.every((index) => index !== undefined)) {
    return;
  }
  const windows = parquetPageWindows(ranges, indexes);
  const locations = nullPrototypeRecord<PageLocation[]>();
  const fetches: ParquetByteRange[] = [];
  let total = 0n;
  for (const [column, { meta }] of projected.entries()) {
    const pages = indexes[column];
    if (!pages) {
      return;
    }
    locations[JSON.stringify(meta.path_in_schema)] = pages;
    total += meta.total_compressed_size;
    if (
      meta.dictionary_page_offset !== undefined &&
      meta.dictionary_page_offset < meta.data_page_offset
    ) {
      fetches.push({
        start: Number(meta.dictionary_page_offset),
        end: Number(meta.data_page_offset),
      });
    }
    for (const [start, end] of windows) {
      const first = pages[parquetPageAt(pages, start)];
      const last = pages[parquetPageAt(pages, end - 1)];
      if (!first || !last) {
        return;
      }
      fetches.push({
        start: Number(first.offset),
        end: Number(last.offset) + last.compressed_page_size,
      });
    }
  }
  function affordable(reads: readonly ParquetByteRange[]): boolean {
    const bytes = reads.reduce(
      (size, range) => size + BigInt(range.end - range.start),
      0n,
    );
    const extraRequests = BigInt(Math.max(0, reads.length - projected.length));
    return bytes * 2n <= total &&
      total - bytes >= extraRequests * 64n * bytesPerKibibyteBigInt;
  }
  const merged = coalesceParquetPageReads(fetches);
  const prefetch = merged && affordable(merged) ? merged : undefined;
  if (!prefetch && !affordable(fetches)) {
    return;
  }
  const columns = group.columns.map(
    ({
      offset_index_offset: _offset,
      offset_index_length: _length,
      ...chunk
    }) => chunk,
  );
  return {
    ranges,
    windows,
    locations,
    rowGroup: { ...group, columns },
    ...(prefetch && { prefetch }),
  };
}
