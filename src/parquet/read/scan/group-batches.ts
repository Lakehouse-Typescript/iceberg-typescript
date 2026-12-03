import { parquetNativeColumns } from '../../../metadata/name-mapping.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import { readAheadBufferBudget } from '../../../io/read/ahead-budget.js';
import type { ModularParquet } from '../../encryption.js';
import type { ColumnData as ParquetChunk, RowGroup } from '../../types.js';
import type { ParquetBuffer } from './buffer.js';
import { readParquetGroupChunks } from './column-read.js';
import {
  indexedBatches,
  matchingParquetRows,
  skippedGroup,
  type GroupBatches,
} from './group-stream.js';
import { parquetIndexSource } from './index-source.js';
import type { ParquetGroupRetention } from './group-retention.js';
import type { ParquetReadLayout, ParquetRowGroup } from '../file/layout.js';
import type {
  CachedParquetRead,
  ParquetProjectionCache,
} from './projection-cache.js';
import type { planParquetPruning } from '../projection/pruning.js';
import type { ParquetRowProjection } from '../projection/rows.js';
import { cachedParquetChunks } from '../scan-cache.js';
import type { selectiveParquetReader } from './selective-read.js';

export interface ParquetSplit {
  range: NonNullable<ParquetReadProjection['parquetRange']>;
  included: readonly boolean[];
}

interface GroupReadOptions {
  source: ParquetBuffer | ModularParquet;
  layout: ParquetReadLayout;
  project: ParquetRowProjection;
  projection: ParquetReadProjection;
  prefix: number | undefined;
  split: ParquetSplit | undefined;
  pruningPlan: ReturnType<typeof planParquetPruning>;
  selective: ReturnType<typeof selectiveParquetReader>;
  cachedFile: CachedParquetRead | undefined;
  cachedProjection: ParquetProjectionCache | undefined;
  footerOffset: number | undefined;
  capturedFile: boolean;
}

function flatPrefixRows(
  group: RowGroup, limit: number, length: number,
  structs: ParquetReadLayout['structs'],
): number | undefined {
  if (limit > length / 2) {
    return;
  }
  const flat = group.columns.every(({ meta_data: column }) => {
    const path = column?.path_in_schema;
    return path &&
      (path.length === 1 || structs?.paths.has(JSON.stringify(path)));
  });
  if (flat) {
    return limit;
  }
}

export function parquetGroupReader({
  source, layout, project, projection, prefix, split, pruningPlan, selective,
  cachedFile, cachedProjection, footerOffset, capturedFile,
}: GroupReadOptions): (
  entry: ParquetRowGroup, retention?: ParquetGroupRetention,
) => Promise<GroupBatches> {
  const { structs, projectGroup, selected, paths } = layout;
  const { parquetPruning: pruning, parquetReadSignal: signal } = projection;
  const indexedCache =
    cachedFile && !structs &&
    [...paths.values()].every((path) => path.length === 1)
      ? cachedFile
      : undefined;

  async function readPrefix(
    group: RowGroup,
    { index, length: rows }: ParquetRowGroup,
    limit: number,
    retention?: ParquetGroupRetention,
  ): Promise<GroupBatches | undefined> {
    const indexes = parquetIndexSource(
      source, group, index, footerOffset, cachedFile,
    );
    const pages = indexes && await (await import('../../page-index.js'))
      .planParquetProjectionPages(indexes, group, selected, [[0, limit]], rows);
    if (pages) {
      const { readIndexedParquetGroup } = await import('./indexed-batches.js');
      const narrowed = await readIndexedParquetGroup({
        source, layout, group, index, length: rows, pages, project,
        prefixRows: limit, prefetch: true, readLimits: projection.readLimits,
        bufferBudget: projection[readAheadBufferBudget],
        retention,
        ...(signal && { signal }),
      });
      return narrowed?.map(({ batch }) => batch);
    }
  }

  // Null means an index made a selection, but the selected pages could not be
  // decoded. Retry that group with full column chunks.
  async function readFilteredPages(
    group: RowGroup,
    { group: originalGroup, index, length }: ParquetRowGroup,
    retention?: ParquetGroupRetention,
  ): Promise<GroupBatches | null | undefined> {
    if (!pruning || !pruningPlan?.pageFields.size) {
      return;
    }
    const indexes = parquetIndexSource(
      source, group, index, footerOffset, cachedFile,
    );
    const mightMatch = pruningPlan.pageMatcher(originalGroup, index);
    const pages = indexes && await (await import('../../page-index.js'))
      .selectParquetPages(
        indexes, group, pruningPlan.pageFields, length, mightMatch, selected,
      );
    if (!pages) {
      return;
    }
    const cached = indexedCache && {
      cache: indexedCache.cache,
      key: `${indexedCache.key}:indexed:${index}`,
    };
    const { readIndexedParquetGroup } = await import('./indexed-batches.js');
    const narrowed = await readIndexedParquetGroup({
      source, layout, group, index, length, pages, project,
      readLimits: projection.readLimits,
      bufferBudget: projection[readAheadBufferBudget],
      retention,
      ...(signal && { signal }),
      ...(cached && { cached }),
    });
    return narrowed
      ? indexedBatches(narrowed, length, (rows) => pruning.onSkip(rows))
      : null;
  }

  const privateChunks = capturedFile && !cachedFile && !pruning && !split;
  const readFull = fullParquetGroupReader({
    source, layout, projection, cachedProjection, privateChunks, project,
  });

  return async (entry, retention) => {
    const { index, length, group: originalGroup } = entry;
    if (length === 0) {
      return [];
    }
    if (split && !split.included[index]) {
      return skippedGroup(length, split.range);
    }
    if (pruningPlan?.matchGroup && pruning) {
      const match = await pruningPlan.matchGroup(originalGroup, index, length);
      if (match === 'none') {
        return skippedGroup(length, pruning);
      }
      if (match === 'all') {
        return [matchingParquetRows(length)];
      }
    }
    const group = projectGroup(originalGroup);
    const limit = prefix === undefined ? length : prefix - entry.start;
    if (
      !('group' in source) && limit <= length / 2 && !structs &&
      group.columns.some((column) => column.offset_index_offset)
    ) {
      const limited = await readPrefix(group, entry, limit, retention);
      if (limited) {
        return limited;
      }
    }
    const pages = pruning && pruningPlan?.pageFields.size
      ? await readFilteredPages(group, entry, retention)
      : undefined;
    if (pages) {
      return pages;
    }
    if (pages === undefined && selective?.active) {
      const batches = await selective.read(entry, group, project, retention);
      if (batches) {
        return batches;
      }
    }
    return readFull(group, entry, retention, limit);
  };
}

interface FullGroupReadOptions {
  source: ParquetBuffer | ModularParquet;
  layout: ParquetReadLayout;
  projection: ParquetReadProjection;
  cachedProjection: ParquetProjectionCache | undefined;
  privateChunks: boolean;
  project: ParquetRowProjection;
}

function fullParquetGroupReader({
  source, layout, projection, cachedProjection, privateChunks, project,
}: FullGroupReadOptions) {
  const { names, structs } = layout;
  const nativeColumns = projection[parquetNativeColumns];
  // A flat page has one value or null per row in every leaf.
  const flatStructs = structs?.schema.every(
    (element, index) => index === 0 ||
      (element.type && !element.num_children &&
        element.repetition_type !== 'REPEATED'),
  );
  const canReadPrefix = !('group' in source) && !cachedProjection &&
    (!structs || flatStructs);
  return async function (
    group: RowGroup,
    { index, length }: ParquetRowGroup,
    retention: ParquetGroupRetention | undefined,
    limit: number,
  ): Promise<GroupBatches> {
    const end = Math.min(limit, length);
    const prefixRows = canReadPrefix
      ? flatPrefixRows(group, limit, length, structs) : undefined;
    const key = cachedProjection && `${cachedProjection.prefix}:${index}`;
    const cached =
      key === undefined ? undefined : cachedProjection?.cache.get(key);
    let saved: ReadonlyMap<string, ParquetChunk[]> | undefined;
    if (cached?.kind === 'group') {
      const chunks = cachedParquetChunks(cached);
      if (
        cached.complete &&
        (!cachedProjection?.shareIntegers ||
          names.every((name) => chunks.has(name)))
      ) {
        retention?.retain(chunks);
        return [project.fromChunks(chunks, 0, end, structs)];
      }
      saved = chunks;
    }
    const chunks = await readParquetGroupChunks(
      source, projection, layout, group, index, length, saved, retention,
      prefixRows,
    );
    if (cachedProjection && key !== undefined) {
      const { cache, shareIntegers } = cachedProjection;
      if (shareIntegers) {
        cache.rememberIntegerGroup(key, chunks);
      } else if (!saved) {
        cache.rememberGroup(key, chunks, false, nativeColumns);
      }
    }
    return [
      project.fromChunks(
        chunks, 0, end, structs, privateChunks,
      ),
    ];
  };
}
