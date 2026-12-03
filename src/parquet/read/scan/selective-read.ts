import type { ParquetReadProjection } from '../../../io/read/projection.js';
import type { Row } from '../../../rows/index.js';
import type { ParquetGroupRetention } from './group-retention.js';
import { readAheadBufferBudget } from '../../../io/read/ahead-budget.js';
import type { RowBatch } from '../../../rows/batches.js';
import type { ModularParquet } from '../../encryption.js';
import {
  planParquetProjectionPages,
  type PageRanges,
} from '../../page-index.js';
import { parquetChildById } from '../../schema.js';
import type { FileMetaData, RowGroup, SchemaTree } from '../../types.js';
import type { ParquetBuffer } from './buffer.js';
import { readParquetGroupChunks } from './column-read.js';
import {
  indexedBatches,
  skippedGroup,
  type GroupBatches,
} from './group-stream.js';
import { parquetIndexSource } from './index-source.js';
import { readIndexedParquetGroup } from './indexed-batches.js';
import {
  parquetReadLayout,
  type ParquetReadLayout,
  type ParquetRowGroup,
} from '../file/layout.js';
import type { CachedParquetRead } from './projection-cache.js';
import {
  parquetRecordReader,
  type ParquetRowProjection,
} from '../projection/rows.js';
import { bytesPerKibibyteBigInt } from '../../../units/bytes.js';

type ParquetFilter = NonNullable<ParquetReadProjection['parquetFilter']>;

function parquetMatchingRows(
  batch: RowBatch,
  filter: ParquetFilter,
): PageRanges | undefined {
  const columns = batch.readColumns?.();
  if (!columns) {
    return;
  }
  const input: unknown[] = [];
  const row: Row = { __proto__: null };
  const ranges: PageRanges = [];
  let matched = 0;
  for (let index = 0; index < columns.rowCount; index++) {
    columns.readRow(input);
    row[filter.field.name] = input[0];
    if (!filter.matches(row)) {
      continue;
    }
    const last = ranges.at(-1);
    if (last?.[1] === index) {
      last[1]++;
    } else {
      ranges.push([index, index + 1]);
    }
    if (++matched * 4 > columns.rowCount || ranges.length > 256) {
      return;
    }
  }
  return ranges;
}

function worthSelectiveRead(
  group: RowGroup,
  selected: ReadonlySet<string>,
  filterPath: string,
): boolean {
  let predicateBytes: bigint | undefined;
  let projectedBytes = 0n;
  for (const chunk of group.columns) {
    const meta = chunk.meta_data;
    if (!meta) {
      continue;
    }
    const path = JSON.stringify(meta.path_in_schema);
    if (!selected.has(path)) {
      continue;
    }
    if (path === filterPath) {
      predicateBytes = meta.total_compressed_size;
    } else {
      if (!chunk.offset_index_offset || !chunk.offset_index_length) {
        return false;
      }
      projectedBytes += meta.total_compressed_size;
    }
  }
  return predicateBytes !== undefined &&
    projectedBytes >= 256n * bytesPerKibibyteBigInt &&
    projectedBytes >= predicateBytes * 8n;
}

interface SelectiveReadOptions {
  source: ParquetBuffer | ModularParquet;
  metadata: FileMetaData;
  tree: SchemaTree;
  leaves: ReadonlySet<SchemaTree>;
  layout: ParquetReadLayout;
  projection: ParquetReadProjection;
  options: ParquetReadProjection & { aliases: ReadonlyMap<SchemaTree, string> };
  footerOffset: number | undefined;
  cachedFile: CachedParquetRead | undefined;
}

interface SelectiveRead {
  active: boolean;
  read(
    entry: ParquetRowGroup,
    group: RowGroup,
    project: ParquetRowProjection,
    retention?: ParquetGroupRetention,
  ): Promise<GroupBatches | undefined>;
}

export function selectiveParquetReader({
  source, metadata, tree, leaves, layout, projection, options,
  footerOffset, cachedFile,
}: SelectiveReadOptions): SelectiveRead | undefined {
  const { parquetFilter: filter, parquetPruning: pruning } = projection;
  if (!filter || !pruning || leaves.size <= 1) {
    return;
  }
  const leaf = parquetChildById(tree, filter.field.id);
  const path = leaf && leaves.has(leaf) &&
    JSON.stringify(layout.paths.get(JSON.stringify(leaf.path)));
  if (!leaf || !path) {
    return;
  }
  const modular = 'group' in source;
  const { aliases } = options;
  let filterLayout: ParquetReadLayout | undefined;
  let projectedLayout: ParquetReadLayout | undefined;
  let filterProject: ParquetRowProjection | undefined;
  const read: SelectiveRead = {
    active: true,
    async read({ group: originalGroup, index, length }, group, project,
      retention,
    ) {
      if (length < 512 || !worthSelectiveRead(group, layout.selected, path)) {
        return;
      }
      filterLayout ??= parquetReadLayout(
        metadata, tree, new Set([leaf]), aliases, modular,
      );
      projectedLayout ??= parquetReadLayout(
        metadata, tree, new Set([...leaves].filter((item) => item !== leaf)),
        aliases, modular,
      );
      filterProject ??= parquetRecordReader(
        tree, [filter.field], options,
      );
      const filterChunks = await readParquetGroupChunks(
        source, projection, filterLayout,
        filterLayout.projectGroup(originalGroup), index, length,
        undefined, retention,
      );
      const ranges = parquetMatchingRows(
        filterProject.fromChunks(filterChunks, 0, length),
        filter,
      );
      if (ranges && !ranges.length) {
        return skippedGroup(length, pruning);
      }
      const projectedGroup = projectedLayout.projectGroup(originalGroup);
      const indexes = ranges && parquetIndexSource(
        source, projectedGroup, index, footerOffset, cachedFile,
      );
      const pages = indexes && (await planParquetProjectionPages(
        indexes, projectedGroup, projectedLayout.selected, ranges, length,
      ));
      if (pages) {
        const signal = projection.parquetReadSignal;
        const batches = await readIndexedParquetGroup({
          source, layout: projectedLayout, group: projectedGroup, index,
          length, pages, project, prefetch: true, filterChunks,
          readLimits: projection.readLimits,
          bufferBudget: projection[readAheadBufferBudget],
          retention,
          ...(signal && { signal }),
        });
        if (batches) {
          return indexedBatches(
            batches, length, (rows) => pruning.onSkip(rows),
          );
        }
      }
      // Reuse the predicate column when the group needs a full read.
      read.active = false;
      const projected = await readParquetGroupChunks(
        source, projection, projectedLayout, projectedGroup, index, length,
        undefined, retention,
      );
      for (const [name, chunks] of filterChunks) {
        projected.set(name, chunks);
      }
      return [
        project.fromChunks(projected, 0, length, projectedLayout.structs),
      ];
    },
  };
  return read;
}
