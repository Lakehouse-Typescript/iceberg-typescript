import type { ModularParquet } from '../../encryption.js';
import { getIcebergErrorCode } from '../../../errors.js';
import type { ReadLimits } from '../../../io/read/limits.js';
import type { ReadAheadBufferBudget } from '../../../io/read/ahead-budget.js';
import type { PageRanges, ParquetPageSelection } from '../../page-index.js';
import type {
  ColumnData as ParquetChunk,
  FileMetaData,
  RowGroup,
} from '../../types.js';
import { parquetRangeBuffer, type ParquetBuffer } from './buffer.js';
import { coversParquetColumns, readParquetChunks } from './column-read.js';
import type { IndexedParquetBatch } from './group-stream.js';
import type { ParquetGroupRetention } from './group-retention.js';
import type { ParquetReadLayout } from '../file/layout.js';
import type { CachedParquetRead } from './projection-cache.js';
import { openPrefetchedParquetPages } from '../file/ranges.js';
import type { ParquetRowProjection } from '../projection/rows.js';
import { cachedParquetChunks } from '../scan-cache.js';

function rememberIndexedChunks(
  cached: CachedParquetRead,
  chunks: Map<string, ParquetChunk[]>,
  decoded: Map<string, ParquetChunk[]>,
  keys: ReadonlyMap<string, string>,
): void {
  for (const [name, values] of decoded) {
    chunks.set(name, values);
    const key = keys.get(name);
    if (key !== undefined) {
      cached.cache.rememberGroup(key, new Map([[name, values]]), true);
    }
  }
}

interface IndexedBatchRead {
  file: ParquetBuffer;
  metadata: FileMetaData;
  length: number;
  names: string[];
  columns?: string[] | undefined;
  pages: ParquetPageSelection;
  project: ParquetRowProjection;
  ranges?: PageRanges;
  filterChunks?: ReadonlyMap<string, ParquetChunk[]> | undefined;
  cached?: CachedParquetRead | undefined;
  readLimits?: ReadLimits | undefined;
  retention?: ParquetGroupRetention | undefined;
  prefixRows?: number | undefined;
}

async function readIndexedParquetBatches({
  file,
  metadata,
  length,
  names,
  columns,
  pages,
  project,
  ranges = pages.ranges,
  filterChunks,
  cached,
  readLimits,
  retention,
  prefixRows,
}: IndexedBatchRead): Promise<IndexedParquetBatch[] | undefined> {
  if (!ranges.length) {
    return [];
  }
  try {
    let chunks: Map<string, ParquetChunk[]> | undefined;
    let required = names;
    let keys: Map<string, string> | undefined;
    const windows = pages.windows ?? pages.ranges;
    if (cached) {
      chunks = new Map();
      keys = new Map();
      required = [];
      const scope = `${cached.key}:${JSON.stringify([windows, ranges])}`;
      for (const name of names) {
        const path = JSON.stringify([name]);
        const locations = pages.locations[path]?.map((location) => [
          Number(location.offset),
          location.compressed_page_size,
          Number(location.first_row_index),
        ]);
        const key = `${scope}:${JSON.stringify([name, locations])}`;
        const hit = cached.cache.get(key);
        const values =
          hit?.kind === 'group' && cachedParquetChunks(hit).get(name);
        if (values) {
          chunks.set(name, values);
        } else {
          required.push(name);
          keys.set(name, key);
        }
      }
    }
    if (!chunks || required.length) {
      const selected = cached ? required : columns;
      const decoded = await readParquetChunks({
        file,
        metadata: {
          ...metadata,
          row_groups: [pages.rowGroup],
          num_rows: BigInt(length),
        },
        ...(selected && { columns: selected }),
        readLimits,
        retention,
        prefixRows,
        pageRangesByGroup: [windows],
        pageLocationsByGroup: [pages.locations],
      });
      if (!coversParquetColumns(decoded, required, ranges, length)) {
        return;
      }
      if (cached && chunks && keys) {
        rememberIndexedChunks(cached, chunks, decoded, keys);
      } else {
        chunks = decoded;
      }
    }
    if (filterChunks) {
      for (const [name, values] of filterChunks) {
        chunks.set(name, values);
      }
    }
    const selectedChunks = chunks;
    if (cached) {
      retention?.retain(selectedChunks);
    }
    return ranges.map(([start, end]) => ({
      start,
      end,
      batch: project.fromChunks(selectedChunks, start, end),
    }));
  } catch (error) {
    if (getIcebergErrorCode(error) === 'DATA_SIZE_LIMIT') {
      throw error;
    }
    // Retry with ordinary column chunks if an advisory page layout fails.
  }
}

async function readModularParquetPages(
  source: ModularParquet,
  {
    layout,
    group,
    index,
    length,
    pages,
    project,
    filterChunks,
    signal,
    readLimits,
    bufferBudget,
    retention,
  }: IndexedGroupRead,
): Promise<IndexedParquetBatch[] | undefined> {
  const result: IndexedParquetBatch[] = [];
  let next = 0;
  try {
    for await (const window of source.pageGroups(
      group,
      index,
      layout.selected,
      pages,
      signal,
      bufferBudget,
      retention,
    )) {
      const [windowRange] = window.ranges;
      if (!windowRange) {
        return;
      }
      const [start, end] = windowRange;
      const first = next;
      let range = pages.ranges[next];
      if (!range || range[0] < start) {
        return;
      }
      while (range && range[1] <= end) {
        range = pages.ranges[++next];
      }
      if (first === next) {
        return;
      }
      const ranges = pages.ranges.slice(first, next);
      const batches = await readIndexedParquetBatches({
        file: window.file,
        metadata: layout.physical,
        length,
        names: layout.names,
        pages: window,
        project,
        ranges,
        filterChunks,
        readLimits,
        retention,
      });
      if (!batches) {
        return;
      }
      for (const batch of batches) {
        result.push(batch);
      }
    }
    if (next === pages.ranges.length) {
      return result;
    }
  } catch (error) {
    if (getIcebergErrorCode(error) === 'DATA_SIZE_LIMIT') {
      throw error;
    }
    // Retry the original chunks if an indexed window cannot be opened.
  }
}

interface IndexedGroupRead {
  source: ParquetBuffer | ModularParquet;
  layout: ParquetReadLayout;
  group: RowGroup;
  index: number;
  length: number;
  pages: ParquetPageSelection;
  project: ParquetRowProjection;
  prefetch?: boolean;
  filterChunks?: ReadonlyMap<string, ParquetChunk[]>;
  cached?: CachedParquetRead;
  signal?: AbortSignal;
  readLimits?: ReadLimits | undefined;
  bufferBudget?: ReadAheadBufferBudget | undefined;
  retention?: ParquetGroupRetention | undefined;
  prefixRows?: number | undefined;
}

export async function readIndexedParquetGroup(
  read: IndexedGroupRead,
): Promise<IndexedParquetBatch[] | undefined> {
  const { source } = read;
  if ('group' in source) {
    return readModularParquetPages(source, read);
  }
  const {
    layout,
    length,
    pages,
    project,
    prefetch,
    filterChunks,
    cached,
    signal,
    readLimits,
    bufferBudget,
    retention,
    prefixRows,
  } = read;
  const prefetched =
    prefetch && pages.prefetch && source.ranges
      ? await openPrefetchedParquetPages(
          source.ranges,
          pages.prefetch,
          signal,
          bufferBudget,
          retention?.speculative(),
        )
      : undefined;
  try {
    const file = prefetched ? parquetRangeBuffer(prefetched.file) : source;
    return await readIndexedParquetBatches({
      file,
      metadata: layout.physical,
      length,
      names: layout.names,
      columns: layout.columns,
      pages,
      project,
      filterChunks,
      cached,
      readLimits,
      retention,
      prefixRows,
    });
  } finally {
    prefetched?.close?.();
  }
}
