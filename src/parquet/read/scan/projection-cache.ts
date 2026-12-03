import type { Schema } from '../../../metadata/index.js';
import { parquetNativeColumns } from '../../../metadata/name-mapping.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import type { RowBatch } from '../../../rows/batches.js';
import { parquetChildById, parquetSchema } from '../../schema.js';
import type {
  ColumnData as ParquetChunk,
  FileMetaData,
  RowGroup,
  SchemaTree,
} from '../../types.js';
import { parquetFileRows } from './file-layout.js';
import {
  parquetAliases,
  parquetReadLayout,
  type ParquetFooterLayout,
  type ParquetReadLayout,
  type ParquetRowGroup,
} from '../file/layout.js';
import {
  parquetRecordReader,
  type ParquetRowProjection,
} from '../projection/rows.js';
import { cachedParquetChunks, type ParquetScanCache } from '../scan-cache.js';
import { bytesPerKibibyte } from '../../../units/bytes.js';

export interface CachedParquetRead {
  cache: ParquetScanCache;
  key: string;
}

function parquetFooterLayout(
  metadata: FileMetaData,
  cached: CachedParquetRead,
): ParquetFooterLayout {
  const saved = cached.cache.get(cached.key);
  if (
    saved?.kind === 'footer' &&
    saved.footer.metadata === metadata &&
    saved.footerLayout
  ) {
    return saved.footerLayout;
  }
  const tree = parquetSchema(metadata);
  const leafOrdinals = new Map<SchemaTree, number>();
  function visit(node: SchemaTree): void {
    if (!node.children.length) {
      leafOrdinals.set(node, leafOrdinals.size);
    } else {
      for (const child of node.children) {
        visit(child);
      }
    }
  }
  visit(tree);
  const layouts = new Map<
    string,
    { layout: ParquetReadLayout; pathsKey: string }
  >();
  const footerLayout = {
    tree,
    aliases: parquetAliases(tree),
    ...parquetFileRows(metadata),
    leafOrdinals,
    layouts,
  };
  const columns = metadata.row_groups.reduce(
    (sum, group) => sum + group.columns.length,
    0,
  );
  // Reserve space for the physical schema and every projected row-group copy.
  const bytes =
    2560 +
    metadata.metadata_length * 4 +
    metadata.schema.length * 1536 +
    footerLayout.groups.length * 160 +
    columns * 1280;
  cached.cache.rememberFooterLayout(cached.key, metadata, footerLayout, bytes);
  return footerLayout;
}

export function cachedParquetReadLayout(
  metadata: FileMetaData,
  footerLayout: ParquetFooterLayout,
  leaves: ReadonlySet<SchemaTree>,
) {
  const key = [...leaves]
    .map((leaf) => footerLayout.leafOrdinals.get(leaf))
    .join(',');
  const saved = footerLayout.layouts.get(key);
  if (saved) {
    return saved;
  }
  const original = parquetReadLayout(
    metadata,
    footerLayout.tree,
    leaves,
    footerLayout.aliases,
    false,
  );
  const groups = new WeakMap<RowGroup, RowGroup>();
  const layout: ParquetReadLayout = {
    ...original,
    projectGroup(group) {
      const saved = groups.get(group);
      if (saved) {
        return saved;
      }
      const projected = original.projectGroup(group);
      groups.set(group, projected);
      return projected;
    },
  };
  const result = { layout, pathsKey: JSON.stringify([...layout.paths]) };
  if (footerLayout.layouts.size < 4) {
    footerLayout.layouts.set(key, result);
  }
  return result;
}

interface CachedIntegerProjection {
  readonly reader: ParquetRowProjection;
  readonly names: readonly string[];
  readonly groups: readonly { key: string; length: number }[];
  readonly batches: WeakMap<ReadonlyMap<string, ParquetChunk[]>, RowBatch>;
}

// A prepared projection keeps its footer's layout, while the group cache owns
// the decoded pages.
const integerProjections = new WeakMap<
  ParquetFooterLayout,
  Map<string, CachedIntegerProjection>
>();

function canReuseParquetProjection(projection: ParquetReadProjection): boolean {
  return (
    !projection.nameMapping &&
    !projection.resolveSchema &&
    !projection.validationSchema &&
    !projection.onFileLayout
  );
}

function parquetIntegerProjectionKey(
  schema: Schema,
  projection: ParquetReadProjection,
  groupCount: number,
): string | undefined {
  const nativeColumns = projection[parquetNativeColumns];
  // Arrow can apply its integer range to a single group of decoded pages.
  const filterDecodedGroup =
    projection.parquetFilterDecodedIntegers && groupCount === 1;
  if (
    !projection.parquetRange &&
    (!projection.parquetPruning || filterDecodedGroup) &&
    !projection.validateStoredSchema &&
    nativeColumns !== 'nested' &&
    schema.fields.length > 0 &&
    schema.fields.every((field) => field.required && field.type === 'int')
  ) {
    return JSON.stringify([
      nativeColumns,
      schema.fields.map(({ id, name }) => [id, name]),
    ]);
  }
}

function cachedIntegerBatches(
  prepared: CachedIntegerProjection,
  cache: ParquetScanCache,
): RowBatch[] | undefined {
  const batches: RowBatch[] = [];
  for (const { key, length } of prepared.groups) {
    const cached = cache.get(key);
    if (cached?.kind !== 'group' || !cached.complete) {
      return;
    }
    const chunks = cachedParquetChunks(cached);
    let batch = prepared.batches.get(chunks);
    if (!batch) {
      if (!prepared.names.every((name) => chunks.has(name))) {
        return;
      }
      batch = prepared.reader.fromChunks(chunks, 0, length);
      prepared.batches.set(chunks, batch);
    }
    batches.push(batch);
  }
  return batches;
}

export function reusableParquetFooter(
  metadata: FileMetaData,
  projection: ParquetReadProjection,
  cachedFile?: CachedParquetRead,
): ParquetFooterLayout | undefined {
  if (
    cachedFile &&
    canReuseParquetProjection(projection) &&
    metadata.metadata_length <= 64 * bytesPerKibibyte &&
    metadata.schema.length <= 64 &&
    metadata.row_groups.length <= 8 &&
    metadata.schema.length * metadata.row_groups.length <= 256
  ) {
    return parquetFooterLayout(metadata, cachedFile);
  }
}

export function tryCachedIntegerBatches(
  schema: Schema,
  projection: ParquetReadProjection,
  footer: ParquetFooterLayout,
  cache: ParquetScanCache,
  signal?: AbortSignal,
): RowBatch[] | undefined {
  if (!canReuseParquetProjection(projection)) {
    return;
  }
  const key = parquetIntegerProjectionKey(
    schema, projection, footer.groups.length,
  );
  const prepared = key === undefined
    ? undefined
    : integerProjections.get(footer)?.get(key);
  if (prepared) {
    signal?.throwIfAborted();
    projection.parquetReadSignal?.throwIfAborted();
    return cachedIntegerBatches(prepared, cache);
  }
}

export interface ParquetProjectionCache {
  cache: ParquetScanCache;
  prefix: string;
  shareIntegers: boolean;
}

interface CacheProjection {
  file: CachedParquetRead;
  footer: ParquetFooterLayout | undefined;
  tree: SchemaTree;
  schema: Schema;
  projection: ParquetReadProjection;
  streamRowGroups: boolean;
  groups: readonly ParquetRowGroup[];
  layout: ParquetReadLayout;
  pathsKey: string | undefined;
  aliases: ReadonlyMap<SchemaTree, string>;
}

export function cacheParquetProjection({
  file, footer, tree, schema, projection, streamRowGroups, groups, layout,
  pathsKey, aliases,
}: CacheProjection): ParquetProjectionCache {
  const integerKey = footer && streamRowGroups
    ? parquetIntegerProjectionKey(schema, projection, footer.groups.length)
    : undefined;
  const integerLeaves = integerKey !== undefined && !layout.structs
    ? schema.fields.map(({ id }) => parquetChildById(tree, id))
    : undefined;
  const shareIntegers = integerLeaves?.every(
    (column) =>
      column?.element.type === 'INT32' &&
      column.children.length === 0 &&
      column.element.repetition_type === 'REQUIRED' &&
      !column.element.logical_type &&
      !column.element.converted_type,
  ) === true;
  const native = projection[parquetNativeColumns];
  // Required INT32 pages can be shared across physical column projections.
  const prefix = shareIntegers
    ? `${file.key}:required-int32`
    : `${file.key}:${native ? native + ':' : ''}${
        pathsKey ?? JSON.stringify([...layout.paths])}`;
  if (
    footer &&
    integerKey !== undefined &&
    integerLeaves?.every(
      (column) =>
        column?.element.type === 'INT32' && column.children.length === 0,
    )
  ) {
    rememberIntegerProjection(
      footer, integerKey, tree, schema, aliases, groups, prefix, layout.names,
    );
  }
  return { cache: file.cache, prefix, shareIntegers };
}

function rememberIntegerProjection(
  footer: ParquetFooterLayout,
  key: string,
  tree: SchemaTree,
  schema: Schema,
  aliases: ReadonlyMap<SchemaTree, string>,
  groups: readonly ParquetRowGroup[],
  prefix: string,
  names: readonly string[],
): void {
  let plans = integerProjections.get(footer);
  if (!plans) {
    integerProjections.set(footer, (plans = new Map()));
  }
  if (!plans.has(key) && plans.size < 4) {
    // These stored fields need no identity defaults or caller conversions.
    plans.set(key, {
      reader: parquetRecordReader(tree, schema.fields, { aliases }),
      names,
      batches: new WeakMap(),
      groups: groups.flatMap(({ length, index }) =>
        length > 0 ? [{ key: `${prefix}:${index}`, length }] : [],
      ),
    });
  }
}
