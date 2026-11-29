import { ManifestContent } from '../manifests/wire.js';
import { IcebergError } from '../errors.js';
import type { EncryptionWriteOptions } from '../encryption/index.js';
import type { FileIO } from '../io/file-io.js';
import { manifestTargetSize } from './manifest-merge.js';
import { EntryStatus, loadManifest } from '../manifests/index.js';
import type {
  ContentFileDescriptor,
  HistoricalPartitionLayout,
  ManifestEntry,
  ManifestFile,
} from '../manifests/index.js';
import { partitionSpecsById } from '../metadata/index.js';
import type { PartitionSpec, Snapshot, TableMetadata }
  from '../metadata/index.js';
import type { OrcReadOptions } from '../orc/read/encryption.js';
import { loadSnapshotManifests } from '../manifests/snapshot-manifests.js';
import { refreshV4ManifestStatistics } from './refresh-manifest-statistics.js';
import type {
  BranchCommitOptions, SnapshotWriteOptions,
} from '../write/control.js';

type ClusterKey = string | number | bigint | boolean;

export interface RewriteManifestsOptions
  extends SnapshotWriteOptions, BranchCommitOptions {
  encryption?: EncryptionWriteOptions;
  targetSizeBytes?: number;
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
  if (content !== 'data' && content !== 'deletes' && content !== 'all') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid manifest rewrite content',
    );
  }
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
  const kept: ManifestFile[] = [];
  const specs = partitionSpecsById(table);
  const groupsByLayout = new Map<
    string,
    {
      spec: PartitionSpec;
      content: ManifestFile['content'];
      historicalLayout: HistoricalPartitionLayout | undefined;
      clusters: Map<ClusterKey, ManifestEntry[]>;
    }
  >();
  let replaced = 0;
  let processed = 0;
  for (const manifest of prior) {
    options.signal?.throwIfAborted();
    if (
      (content !== 'all' &&
        (manifest.content === ManifestContent.Data) !== (content === 'data')) ||
      (legacyPaths && !legacyPaths.has(manifest.path)) ||
      (options.rewriteIf && !options.rewriteIf(structuredClone(manifest)))
    ) {
      kept.push(manifest);
      continue;
    }
    replaced++;
    const spec = specs.get(manifest.partitionSpecId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing partition spec ${manifest.partitionSpecId}`,
      );
    }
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
