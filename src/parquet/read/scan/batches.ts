import type { Schema } from '../../../metadata/index.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import {
  createReadAheadBufferBudget, readAheadBufferBudget, readAheadDemand,
} from '../../../io/read/ahead-budget.js';
import type { RowBatch } from '../../../rows/batches.js';
import type { ModularParquet } from '../../encryption.js';
import {
  parquetRowGroupMidpoint,
  type ParquetPruningStatistics,
} from '../../layout.js';
import { parquetSchema } from '../../schema.js';
import type { FileMetaData, RowGroup, SchemaTree } from '../../types.js';
import type { ParquetBuffer } from './buffer.js';
import { readFullParquetChunks } from './column-read.js';
import {
  parquetFileRows,
  parquetPrefixGroups,
  reportParquetFileLayout,
  resolveParquetReadSchema,
} from './file-layout.js';
import { parquetGroupReader, type ParquetSplit } from './group-batches.js';
import { matchingParquetRows, streamParquetGroups } from './group-stream.js';
import {
  parquetAliases,
  parquetReadLayout,
  projectedParquetLeaves,
  type ParquetFooterLayout,
  type ParquetReadLayout,
  type ParquetRowGroup,
} from '../file/layout.js';
import {
  cachedParquetReadLayout,
  cacheParquetProjection,
  reusableParquetFooter,
  type CachedParquetRead,
} from './projection-cache.js';
import type { ParquetMembership } from '../pruning/types.js';
import {
  parquetRecordReader,
  type ParquetRowProjection,
} from '../projection/rows.js';
import { bytesPerMebibyteBigInt } from '../../../units/bytes.js';

export type ParquetFileReader = (
  schema: Schema,
  options?: ParquetReadProjection,
  signal?: AbortSignal,
) => AsyncGenerator<RowBatch, void, unknown> | RowBatch[];

interface ParquetBatchOptions {
  streamRowGroups: boolean;
  bufferSmallGroups?: boolean;
  statistics?: ParquetPruningStatistics | undefined;
  membership?: ParquetMembership | undefined;
  footerOffset?: number;
  cachedFile?: CachedParquetRead | undefined;
}

function parquetSplit(
  range: ParquetReadProjection['parquetRange'],
  groups: readonly ParquetRowGroup[],
): ParquetSplit | undefined {
  if (range) {
    return {
      range,
      included: groups.map(({ group, length }) => {
        if (!length) {
          return false;
        }
        const midpoint = parquetRowGroupMidpoint(group);
        return range.start <= midpoint && midpoint < range.end;
      }),
    };
  }
}

function* unprojectedBatches(
  project: ParquetRowProjection,
  allMatch: boolean,
  count: number,
  groups: readonly ParquetRowGroup[],
  split?: ParquetSplit,
): Iterable<RowBatch, void, unknown> {
  if (!split) {
    yield allMatch ? matchingParquetRows(count) :
      project.fromChunks(new Map(), 0, count);
    return;
  }
  for (const { index, length } of groups) {
    if (split.included[index]) {
      yield allMatch ? matchingParquetRows(length) :
        project.fromChunks(new Map(), 0, length);
    } else if (length) {
      split.range.onSkip(BigInt(length));
    }
  }
}

function parquetPrefix(
  projection: ParquetReadProjection,
  streamRowGroups: boolean,
): number | undefined {
  if (
    streamRowGroups && !projection.parquetPruning &&
    !projection.parquetRange && !projection.parquetFilter
  ) {
    return projection.parquetFilePrefix;
  }
}

function projectedLayout(
  metadata: FileMetaData,
  tree: SchemaTree,
  leaves: ReadonlySet<SchemaTree>,
  aliases: ReadonlyMap<SchemaTree, string>,
  modular: boolean,
  footer: ParquetFooterLayout | undefined,
) {
  if (footer && !modular) {
    return cachedParquetReadLayout(metadata, footer, leaves);
  }
  return {
    layout: parquetReadLayout(metadata, tree, leaves, aliases, modular),
    pathsKey: undefined,
  };
}

function scopeReadAhead(
  projection: ParquetReadProjection,
): ParquetReadProjection {
  if (projection[readAheadBufferBudget]) {
    return projection;
  }
  const budget = createReadAheadBufferBudget(
    projection.readLimits?.readAheadBufferBytes,
  );
  return budget
    ? { ...projection, [readAheadBufferBudget]: budget }
    : projection;
}

function smallProjectedGroups(
  layout: ParquetReadLayout,
  groups: readonly RowGroup[],
  projection: ParquetReadProjection,
  count: number,
  prefix: number | undefined,
): RowGroup[] | undefined {
  if (
    count > 262_144 || (prefix !== undefined && prefix < count) ||
    layout.flatNames.length > 8 || layout.structs ||
    projection.parquetFilter || projection.parquetPruning ||
    projection.readLimits ||
    projection.parquetRowGroupConcurrency !== undefined
  ) {
    return;
  }
  const projected = groups.map(layout.projectGroup);
  let budget = 16n * bytesPerMebibyteBigInt;
  for (const group of projected) {
    for (const chunk of group.columns) {
      const column = chunk.meta_data;
      if (
        !column || chunk.file_path || chunk.encrypted_column_metadata ||
        column.path_in_schema.length !== 1 || column.type === 'BYTE_ARRAY' ||
        column.type === 'FIXED_LEN_BYTE_ARRAY'
      ) {
        return;
      }
      const {
        total_uncompressed_size: uncompressedSize,
        total_compressed_size: compressedSize,
      } = column;
      budget -= uncompressedSize + compressedSize;
      if (budget < 0n || uncompressedSize < 0n || compressedSize < 0n) {
        return;
      }
    }
  }
  return projected;
}

interface FullParquetScan {
  source: ParquetBuffer | ModularParquet;
  layout: ParquetReadLayout;
  project: ParquetRowProjection;
  metadata: FileMetaData;
  projection: ParquetReadProjection;
  count: number;
  prefix: number | undefined;
  split: ParquetSplit | undefined;
  streamRowGroups: boolean;
  bufferSmallGroups: boolean | undefined;
}

function fullParquetScan({
  source, layout, project, metadata, projection, count, prefix, split,
  streamRowGroups, bufferSmallGroups,
}: FullParquetScan): AsyncGenerator<RowBatch, void, unknown> | undefined {
  if ('group' in source || split) {
    return;
  }
  const { physical, projectGroup, flatNames, columns, structs } = layout;
  let rowGroups: RowGroup[] | undefined;
  if (!streamRowGroups) {
    rowGroups = metadata.row_groups.map(projectGroup);
  } else if (bufferSmallGroups && !projection[readAheadDemand]) {
    rowGroups = smallProjectedGroups(
      layout, metadata.row_groups, projection, count, prefix,
    );
  }
  if (!rowGroups) {
    return;
  }
  const file = source;
  return (async function* () {
    if (count > 0) {
      const chunks = await readFullParquetChunks(
        file, { ...physical, row_groups: rowGroups },
        count, flatNames, projection, columns, structs,
      );
      yield project.fromChunks(chunks, 0, count, structs);
    }
  })();
}

async function* readParquetGroups(
  groups: readonly ParquetRowGroup[],
  readGroup: ReturnType<typeof parquetGroupReader>,
  projection: ParquetReadProjection,
  prefix: number | undefined,
): AsyncGenerator<RowBatch, void, unknown> {
  const concurrency = projection.parquetRowGroupConcurrency ??
    (prefix === undefined ? 1 : 3);
  if (!projection[readAheadDemand] &&
      (concurrency === 1 || groups.length < 2)) {
    for (const group of groups) {
      for (const batch of await readGroup(group)) {
        yield batch;
      }
    }
    return;
  }
  yield* streamParquetGroups(groups, concurrency, readGroup, projection);
}

export async function* parquetBatches(
  readSource: ParquetBuffer | ModularParquet | (() => ParquetBuffer),
  metadata: FileMetaData,
  requested: Schema,
  projection: ParquetReadProjection,
  { streamRowGroups, bufferSmallGroups, statistics, membership, footerOffset,
    cachedFile }:
    ParquetBatchOptions,
): AsyncGenerator<RowBatch, void, unknown> {
  projection = scopeReadAhead(projection);
  const demand = projection[readAheadDemand];
  streamRowGroups ||= demand !== undefined;
  const footer = reusableParquetFooter(metadata, projection, cachedFile);
  const source = typeof readSource === 'function' ? readSource() : readSource;
  const tree = footer?.tree ?? parquetSchema(metadata);
  const schema = resolveParquetReadSchema(
    metadata, tree, requested, projection,
  );
  if (schema === null) {
    return;
  }
  reportParquetFileLayout(metadata, tree, projection);

  const aliases = footer?.aliases ?? parquetAliases(tree);
  const options = { ...projection, aliases };
  const project = parquetRecordReader(tree, schema.fields, options);
  const leaves = projectedParquetLeaves(tree, schema.fields, options);
  const fileRows = footer ?? parquetFileRows(metadata);
  const { count } = fileRows;
  const prefix = parquetPrefix(projection, streamRowGroups);
  const groups = parquetPrefixGroups(fileRows, prefix);
  const pruning = projection.parquetPruning;
  const pruningReader = pruning && await import('../projection/pruning.js');
  const missingColumns =
    pruningReader?.parquetMissingColumns(tree, schema, options) ?? [];
  const missingMatch = pruningReader?.matchMissingParquetColumns(
    pruning, missingColumns, count, leaves.size === 0,
  ) ?? 'some';
  if (missingMatch === 'none') {
    pruning?.onSkip(BigInt(count));
    return;
  }
  const split = parquetSplit(projection.parquetRange, groups);
  if (!leaves.size) {
    for (const batch of unprojectedBatches(
      project, missingMatch === 'all', count, groups, split,
    )) {
      yield batch;
    }
    return;
  }

  const modular = 'group' in source;
  const { layout, pathsKey } = projectedLayout(
    metadata, tree, leaves, aliases, modular, footer,
  );
  const pruningPlan = pruningReader?.planParquetPruning({
    tree, schema, options, statistics, membership, missingColumns,
    paths: layout.paths, rowGroupCount: groups.length,
  });
  const cachedProjection = cachedFile && cacheParquetProjection({
    file: cachedFile, footer, tree, schema, projection, streamRowGroups, groups,
    layout, pathsKey, aliases,
  });

  const fullScan = fullParquetScan({
    source, layout, project, metadata, projection, count, prefix, split,
    streamRowGroups, bufferSmallGroups,
  });
  if (fullScan) {
    yield* fullScan;
    return;
  }
  const selective = projection.parquetFilter && pruning && leaves.size > 1
    ? (await import('./selective-read.js')).selectiveParquetReader({
        source, metadata, tree, leaves, layout, projection, options,
        footerOffset, cachedFile,
      })
    : undefined;
  const readGroup = parquetGroupReader({
    source, layout, project, projection, prefix, split, pruningPlan, selective,
    cachedFile, cachedProjection, footerOffset,
    capturedFile: typeof readSource === 'function',
  });

  yield* readParquetGroups(groups, readGroup, projection, prefix);
}
