import { nullPrototypeRecord } from '../../metadata/index.js';
import { lowerBound } from '../../values/binary-search.js';
import type { ReadAheadBufferBudget } from '../../io/read/ahead-budget.js';
import type { ParquetDictionaryReader } from '../dictionary.js';
import type { ParquetPruningStatistics } from '../layout.js';
import { parquetPageWindows } from '../page-index.js';
import type {
  PageLocation, PageRanges, ParquetIndexSource, ParquetPageSelection,
} from '../page-index.js';
import type { ParquetBloomReader } from '../read/encoding/bloom.js';
import { openPrefetchedParquetPages } from '../read/file/ranges.js';
import type { AsyncBuffer, FileMetaData, RowGroup } from '../types.js';
import type { ParquetGroupRetention } from '../read/scan/group-retention.js';
import { plainMagic } from './modules.js';
import type { PlainChunk, ReaderOptions } from './read-group.js';
import { readGroupColumns } from './read-group.js';
import {
  modularBloom, modularDictionary, modularPageIndexes,
} from './read-indexes.js';

function modularPageWindows(
  group: RowGroup,
  selected: ReadonlySet<string>,
  plan: ParquetPageSelection,
): PageRanges {
  if (plan.windows) {
    return plan.windows;
  }
  if (plan.ranges.length < 2) {
    return plan.ranges;
  }
  const projected = group.columns.flatMap(({ meta_data: column }) =>
    column && selected.has(JSON.stringify(column.path_in_schema))
      ? [plan.locations[JSON.stringify(column.path_in_schema)]]
      : [],
  );
  // Merge windows that would fetch the same page. An unindexed column needs its
  // entire chunk.
  return parquetPageWindows(plan.ranges, projected);
}

function segmentedPlaintext(parts: readonly Uint8Array[], size: number) {
  const starts: number[] = [];
  let position = 0;
  for (const part of parts) {
    starts.push(position);
    position += part.length;
  }
  return (start: number, end = size): ArrayBuffer => {
    const bytes = new Uint8Array(end - start);
    const first = lowerBound(starts.length, (index) =>
      (starts[index + 1] ?? size) <= start ? -1 : 0,
    );
    let offset = 0;
    for (let index = first; offset < bytes.length; index++) {
      const part = parts[index];
      const from = starts[index];
      if (!part || from === undefined) {
        break;
      }
      const slice = part.subarray(Math.max(0, start - from), end - from);
      bytes.set(slice, offset);
      offset += slice.length;
    }
    return bytes.buffer;
  };
}

function plaintextGroup(
  group: RowGroup,
  chunks: readonly (PlainChunk | undefined)[],
  segmented: boolean,
) {
  const parts: Uint8Array[] = [plainMagic];
  const columns: RowGroup['columns'] = [];
  const locations = nullPrototypeRecord<PageLocation[]>();
  let offset = plainMagic.length;
  for (const chunk of chunks) {
    if (!chunk) {
      continue;
    }
    const column = {
      ...chunk.column,
      total_compressed_size: BigInt(chunk.bytes.length),
      data_page_offset: BigInt(offset + chunk.dataOffset),
    };
    if (chunk.dictionary) {
      column.dictionary_page_offset = BigInt(offset);
    } else {
      delete column.dictionary_page_offset;
    }
    delete column.index_page_offset;
    delete column.bloom_filter_offset;
    delete column.bloom_filter_length;
    if (chunk.pages) {
      const path = JSON.stringify(column.path_in_schema);
      locations[path] = chunk.pages.map((page) => ({
        ...page,
        offset: BigInt(offset) + page.offset,
      }));
    }
    columns.push({ file_offset: BigInt(offset), meta_data: column });
    parts.push(chunk.bytes);
    offset += chunk.bytes.length;
  }
  const file: AsyncBuffer = { byteLength: offset, slice: plaintextSlice() };
  return { file, rowGroup: { ...group, columns }, locations };

  function plaintextSlice(): AsyncBuffer['slice'] {
    if (segmented) {
      return segmentedPlaintext(parts, offset);
    }
    const plaintext = Buffer.concat(parts, offset);
    return (start, end) =>
      Uint8Array.from(plaintext.subarray(start, end)).buffer;
  }
}

export interface ModularParquet {
  metadata: FileMetaData;
  statistics?: ParquetPruningStatistics;
  bloom: ParquetBloomReader;
  dictionary: ParquetDictionaryReader;
  pageIndexes(group: RowGroup, ordinal: number): ParquetIndexSource;
  group(
    group: RowGroup,
    ordinal: number,
    selected: ReadonlySet<string>,
    retention?: ParquetGroupRetention,
    signal?: AbortSignal,
  ): Promise<{ file: AsyncBuffer; rowGroup: RowGroup; close?: () => void }>;
  pageGroups(
    group: RowGroup,
    ordinal: number,
    selected: ReadonlySet<string>,
    plan: ParquetPageSelection,
    signal?: AbortSignal,
    bufferBudget?: ReadAheadBufferBudget,
    retention?: ParquetGroupRetention,
  ): AsyncGenerator<
    ParquetPageSelection & { file: AsyncBuffer },
    void,
    unknown
  >;
}

export function modularParquetReader(
  reader: ReaderOptions,
  metadata: FileMetaData,
  statistics?: ParquetPruningStatistics,
): ModularParquet {
  const { file } = reader;
  return {
    metadata,
    ...(statistics && { statistics }),
    bloom: modularBloom(reader),
    dictionary: modularDictionary(reader),
    pageIndexes: modularPageIndexes(reader),
    async group(group, ordinal, selected, retention, signal) {
      const scratch = retention?.speculative()
        ? retention.transient()
        : undefined;
      try {
        const chunks = await readGroupColumns(
          reader, group, ordinal, selected, undefined, scratch, signal,
        );
        const result = plaintextGroup(group, chunks, scratch !== undefined);
        return { ...result, ...(scratch && { close: scratch.release }) };
      } catch (error) {
        scratch?.release();
        throw error;
      }
    },
    async *pageGroups(group, ordinal, selected, plan, signal, bufferBudget,
      retention,
    ) {
      const dictionaries = new Map<number, Buffer>();
      const dictionaryRetention = retention?.transient();
      const prefetched = plan.prefetch
        ? await openPrefetchedParquetPages(
          file, plan.prefetch, signal, bufferBudget, retention?.speculative(),
        )
        : undefined;
      try {
        for (const window of modularPageWindows(group, selected, plan)) {
          const scratch = retention?.speculative()
            ? retention.transient()
            : undefined;
          try {
            const chunks = await readGroupColumns(
              reader, group, ordinal, selected, {
                range: window,
                locations: plan.locations,
                dictionaries,
                dictionaryRetention,
                file: prefetched?.file ?? file,
              }, scratch, signal,
            );
            yield {
              ...plaintextGroup(group, chunks, scratch !== undefined),
              ranges: [window],
            };
          } finally {
            scratch?.release();
          }
        }
      } finally {
        dictionaryRetention?.release();
        prefetched?.close?.();
      }
    },
  };
}
