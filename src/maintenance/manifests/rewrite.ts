import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import type { EncryptionWriteOptions } from '../../encryption/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import { manifestTargetSize } from './merge.js';
import { EntryStatus, loadManifest } from '../../manifests/index.js';
import type {
  ContentFileDescriptor,
  HistoricalPartitionLayout,
  ManifestEntry,
  ManifestFile,
  ManifestReadDescriptor,
} from '../../manifests/index.js';
import { resolveMetadataPath } from '../../metadata/location.js';
import { partitionSpecsById, requirePartitionSpec }
  from '../../metadata/index.js';
import type { PartitionSpec, Snapshot, TableMetadata }
  from '../../metadata/index.js';
import type { OrcReadOptions } from '../../orc/read/encryption.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import { refreshV4ManifestStatistics } from './refresh-statistics.js';
import type {
  BranchCommitOptions, SnapshotWriteOptions,
} from '../../write/control.js';

type ClusterKey = string | number | bigint | boolean;

export interface RewriteManifestsOptions
  extends SnapshotWriteOptions, BranchCommitOptions {
  encryption?: EncryptionWriteOptions;
  targetSizeBytes?: number;
  /**
   * Retain clean manifests that cannot be combined within the target size.
   * Defaults to false.
   */
  skipIfOptimal?: boolean;
  /**
   * Recompute scalar statistics over live rows in the selected native v4 data
   * files.
   */
  refreshStatistics?: boolean;
  /** ORC column key access for statistics refresh. */
  orc?: OrcReadOptions;
  /** Which manifests to rewrite. Defaults to data manifests. */
  content?: 'data' | 'deletes' | 'all';
  rewriteIf?: (manifest: Readonly<ManifestFile>) => boolean;
  clusterBy?: (file: Readonly<ContentFileDescriptor>) => ClusterKey;
}

export interface ManifestRewrite {
  kept: ManifestFile[];
  groups: {
    spec: PartitionSpec;
    content: ManifestFile['content'];
    entries: ManifestEntry[];
    historicalLayout: HistoricalPartitionLayout | undefined;
  }[];
  targetSizeBytes: bigint;
  finalizeV4?: boolean;
  summary: Record<string, string>;
}

function rewriteSettings(
  table: TableMetadata,
  parent: Snapshot | undefined,
  options: RewriteManifestsOptions,
) {
  if (
    options.skipIfOptimal !== undefined &&
    typeof options.skipIfOptimal !== 'boolean'
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid skip-if-optimal setting',
    );
  }
  const sizeOverride = options.targetSizeBytes;
  if (
    sizeOverride !== undefined &&
    (!Number.isSafeInteger(sizeOverride) || sizeOverride <= 0)
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid manifest target size');
  }
  const targetSizeBytes =
    sizeOverride === undefined
      ? manifestTargetSize(table)
      : BigInt(sizeOverride);
  const content = options.content ?? 'data';
  if (
    options.refreshStatistics &&
    (table['format-version'] !== 4 ||
      content !== 'data' ||
      (parent && parent['root-manifest'] === undefined))
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Refreshing file statistics requires native v4 data manifests',
    );
  }
  return { targetSizeBytes, content };
}

function canReuseManifests(
  options: RewriteManifestsOptions,
  table: TableMetadata,
  parent: Snapshot,
  legacyPaths: ReadonlySet<string> | undefined,
): boolean {
  // Explicit rewrite requests may change metadata even when sizes are ideal.
  return !!options.skipIfOptimal && !legacyPaths && !options.clusterBy &&
    !options.refreshStatistics && !options.encryption && !options.orc &&
    !options.transformResolver && options.snapshotSummary === undefined &&
    options.engineName === undefined && options.engineVersion === undefined &&
    (table['format-version'] < 4 || parent['root-manifest'] !== undefined);
}

function isReusableManifest(
  manifest: ManifestReadDescriptor,
  targetSizeBytes: bigint,
  rootManifestPath: string | undefined,
  duplicatePaths: ReadonlySet<string>,
): boolean {
  return manifest.length > 0n && manifest.length <= targetSizeBytes &&
    ((manifest.addedFilesCount ?? 0) > 0 ||
      (manifest.existingFilesCount ?? 0) > 0) &&
    manifest.deletedFilesCount === 0 && manifest.keyMetadata === null &&
    !manifest.legacyAbsolutePaths && !manifest.preview &&
    !manifest.hasPositionChanges && !manifest.columnFilePaths?.length &&
    manifest.path !== rootManifestPath && !duplicatePaths.has(manifest.path) &&
    (!manifest.sourceKey || (!!rootManifestPath && !!manifest.decoded));
}

function reusableManifests(
  selected: readonly ManifestReadDescriptor[],
  prior: readonly ManifestReadDescriptor[],
  target: bigint,
  rootManifestPath: string | undefined,
): Set<ManifestReadDescriptor> {
  const paths = new Set<string>();
  const duplicatePaths = new Set<string>();
  for (const { path } of prior) {
    if (paths.has(path)) {
      duplicatePaths.add(path);
    }
    paths.add(path);
  }
  const groups = new Map<string, ManifestReadDescriptor[]>();
  for (const manifest of selected) {
    const group = `${manifest.content}:${manifest.partitionSpecId}`;
    const manifests = groups.get(group) ?? [];
    manifests.push(manifest);
    groups.set(group, manifests);
  }
  const reusable = new Set<ManifestReadDescriptor>();
  for (const group of groups.values()) {
    let bin: ManifestReadDescriptor[] = [];
    let size = 0n;
    const finish = () => {
      const [manifest] = bin;
      if (
        bin.length === 1 && manifest &&
        isReusableManifest(manifest, target, rootManifestPath, duplicatePaths)
      ) {
        reusable.add(manifest);
      }
    };
    for (const manifest of group.toReversed()) {
      if (manifest.length <= 0n || manifest.length > target) {
        finish();
        bin = [];
        size = 0n;
        continue;
      }
      if (bin.length && size + manifest.length > target) {
        finish();
        bin = [];
        size = 0n;
      }
      bin.push(manifest);
      size += manifest.length;
    }
    finish();
  }
  return reusable;
}

function clusterManifestEntries(
  entries: readonly ManifestEntry[],
  clusters: Map<ClusterKey, ManifestEntry[]>,
  options: RewriteManifestsOptions,
): number {
  let processed = 0;
  for (const entry of entries) {
    options.signal?.throwIfAborted();
    if (entry.status === EntryStatus.Deleted) {
      continue;
    }
    const key = options.clusterBy
      ? options.clusterBy(structuredClone(entry.file))
      : '';
    if (
      typeof key !== 'string' &&
      typeof key !== 'number' &&
      typeof key !== 'bigint' &&
      typeof key !== 'boolean'
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Manifest cluster keys must be strings, numbers, bigints or booleans',
      );
    }
    const cluster = clusters.get(key) ?? [];
    cluster.push({ ...entry, status: EntryStatus.Existing });
    clusters.set(key, cluster);
    processed++;
  }
  return processed;
}

export async function planManifestRewrite(
  io: FileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  options: RewriteManifestsOptions,
  legacyPaths?: ReadonlySet<string>,
): Promise<ManifestRewrite | undefined> {
  const { targetSizeBytes, content } = rewriteSettings(table, parent, options);
  if (!parent) {
    return;
  }

  const prior = await loadSnapshotManifests(
    io, parent, table, options.encryption,
  );
  const selected: ManifestReadDescriptor[] = [];
  const specs = partitionSpecsById(table);
  for (const manifest of prior) {
    options.signal?.throwIfAborted();
    if (
      (content !== 'all' &&
        (manifest.content === ManifestContent.Data) !== (content === 'data')) ||
      (legacyPaths && !legacyPaths.has(manifest.path)) ||
      (options.rewriteIf && !options.rewriteIf(structuredClone(manifest)))
    ) {
      continue;
    }
    requirePartitionSpec(specs, manifest.partitionSpecId);
    selected.push(manifest);
  }
  const reusable = canReuseManifests(options, table, parent, legacyPaths)
    ? reusableManifests(
        selected,
        prior,
        targetSizeBytes,
        parent['root-manifest'] === undefined
          ? undefined
          : resolveMetadataPath(table.location, parent['root-manifest']),
      )
    : new Set<ManifestReadDescriptor>();
  const selectedSet = new Set(selected);
  const kept = prior.filter((manifest) =>
    !selectedSet.has(manifest) || reusable.has(manifest)
  );
  const toRewrite = selected.filter((manifest) => !reusable.has(manifest));
  const groupsByLayout = new Map<
    string,
    {
      spec: PartitionSpec;
      content: ManifestFile['content'];
      historicalLayout: HistoricalPartitionLayout | undefined;
      clusters: Map<ClusterKey, ManifestEntry[]>;
    }
  >();
  const replaced = toRewrite.length;
  let processed = 0;
  for (const manifest of toRewrite) {
    options.signal?.throwIfAborted();
    const spec = requirePartitionSpec(specs, manifest.partitionSpecId);
    const { entries, historicalLayout } = await loadManifest(
      io,
      manifest,
      spec,
      table,
    );
    const layoutKey = JSON.stringify([
      manifest.content,
      manifest.partitionSpecId,
      historicalLayout ? [...historicalLayout.types] : null,
    ]);
    let group = groupsByLayout.get(layoutKey);
    if (!group) {
      group = {
        spec,
        content: manifest.content,
        historicalLayout,
        clusters: new Map<ClusterKey, ManifestEntry[]>(),
      };
      groupsByLayout.set(layoutKey, group);
    }
    processed += clusterManifestEntries(entries, group.clusters, options);
  }
  if (!replaced && !legacyPaths?.size) {
    return;
  }

  const groups = Array.from(groupsByLayout.values()).flatMap(
    ({ spec, content, historicalLayout, clusters }) =>
      Array.from(clusters.values(), (entries) => ({
        spec,
        content,
        entries,
        historicalLayout,
      })),
  );
  if (options.refreshStatistics) {
    await refreshV4ManifestStatistics(
      io,
      table,
      parent,
      groups.flatMap((group) => group.entries),
      options,
    );
  }
  return {
    kept,
    groups,
    targetSizeBytes,
    ...(legacyPaths && { finalizeV4: true }),
    summary: {
      operation: 'replace',
      'manifests-replaced': String(replaced),
      'manifests-kept': String(kept.length),
      'entries-processed': String(processed),
    },
  };
}
