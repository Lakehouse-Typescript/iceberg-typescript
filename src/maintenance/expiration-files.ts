import { IcebergError } from '../errors.js';
import type { EncryptionOptions } from '../encryption/index.js';
import type { FileIO } from '../io/file-io.js';
import { isMissingFile } from '../io/file-error.js';
import type { ManifestEntry } from '../manifests/model.js';
import type { Snapshot, TableMetadata } from '../metadata/index.js';

export type SnapshotCleanupLevel = 'none' | 'metadata-only' | 'all';

export interface SnapshotFileCleanup {
  before: TableMetadata;
  snapshotIds: readonly bigint[];
  level: 'metadata-only' | 'all';
  encryption: EncryptionOptions | undefined;
}

interface SnapshotValidationWorkBudget {
  maximum: number;
  count: number;
}

export { LocalSnapshotCleanupError } from '../commit/errors.js';

async function readForCleanup<T>(
  read: () => Promise<T>,
  allowMissing: boolean,
): Promise<T | undefined> {
  try {
    return await read();
  } catch (error) {
    if (!allowMissing || !isMissingFile(error)) {
      throw error;
    }
    return undefined;
  }
}

async function* cleanupManifests(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  allowMissing: boolean,
  readManifests: ReadonlySet<string>,
  encryption?: EncryptionOptions,
  referencedFiles?: Set<string>,
) {
  const { inlineManifestFile, loadSnapshotManifests } =
    await import('../manifests/snapshot-manifests.js');
  if (
    !snapshot['root-manifest'] &&
    !snapshot['manifest-list'] &&
    snapshot['key-id'] === undefined
  ) {
    for (const path of snapshot.manifests ?? []) {
      if (readManifests.has(path)) {
        yield { path };
        continue;
      }
      const bytes = await readForCleanup(() => io.read(path), allowMissing);
      if (bytes) {
        yield {
          path,
          manifest: inlineManifestFile(
            path,
            bytes,
            snapshot['snapshot-id'],
            table,
            table['format-version'] === 4,
          ),
          bytes,
        };
      }
    }
    return;
  }
  for (const manifest of (await readForCleanup(
    () => loadSnapshotManifests(
      io, snapshot, table, encryption, undefined, referencedFiles,
    ),
    allowMissing,
  )) ?? []) {
    yield { path: manifest.path, manifest };
  }
}

function retainManifestFileLocations(
  files: Set<string>,
  rows: Iterable<ManifestEntry, unknown, unknown>,
  deleted: ManifestEntry['status'],
  workBudget?: SnapshotValidationWorkBudget,
): void {
  for (const { status, file } of rows) {
    consumeSnapshotValidationWork(workBudget);
    if (status === deleted) {
      continue;
    }
    files.add(file.path);
    if (file.deletionVector) {
      files.add(file.deletionVector.location);
    }
    for (const column of file.columnFiles ?? []) {
      files.add(column.location);
    }
  }
}

async function snapshotFiles(
  io: FileIO,
  table: TableMetadata,
  snapshots: Snapshot[],
  includeContent: boolean,
  encryption?: EncryptionOptions,
  allowMissing = false,
  readManifests = new Set<string>(),
  workBudget?: SnapshotValidationWorkBudget,
): Promise<Set<string>> {
  const [
    { EntryStatus },
    { isStatisticsPath, statisticsSnapshotId, tableStatisticsEntries },
    { manifestKey, mayHaveAddedOrExistingFiles },
    { loadManifest },
    { partitionSpecsById },
    { readManifest },
  ] = await Promise.all([
    import('../manifests/wire.js'),
    import('../metadata/statistics.js'),
    import('../manifests/model.js'),
    import('../manifests/read-manifest.js'),
    import('../metadata/layout.js'),
    import('../manifests/avro/read-entries.js'),
  ]);
  const files = new Set<string>();
  const specs = partitionSpecsById(table);
  const ids = new Set(snapshots.map((snapshot) => snapshot['snapshot-id']));
  for (const file of [
    ...tableStatisticsEntries(table),
    ...(table['partition-statistics'] ?? []),
  ]) {
    const id = statisticsSnapshotId(file);
    if (id !== undefined && ids.has(id) && isStatisticsPath(file)) {
      files.add(file['statistics-path']);
    }
  }

  for (const snapshot of snapshots) {
    const referencedFiles = new Set<string>();
    if (snapshot['manifest-list']) {
      files.add(snapshot['manifest-list']);
    }
    if (snapshot['root-manifest']) {
      files.add(snapshot['root-manifest']);
    }
    for await (const { path, manifest, bytes: inlineBytes } of cleanupManifests(
      io,
      table,
      snapshot,
      allowMissing,
      readManifests,
      encryption,
      referencedFiles,
    )) {
      consumeSnapshotValidationWork(workBudget);
      files.add(path);
      for (const location of manifest?.columnFilePaths ?? []) {
        files.add(location);
      }
      if (
        !includeContent ||
        !manifest ||
        !mayHaveAddedOrExistingFiles(manifest)
      ) {
        continue;
      }
      const key = manifestKey(manifest);
      if (readManifests.has(key)) {
        continue;
      }
      const spec = specs.get(manifest.partitionSpecId);
      if (!spec) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Unknown manifest partition spec ${manifest.partitionSpecId}`,
        );
      }
      readManifests.add(key);
      const rows = inlineBytes
        ? readManifest(inlineBytes, manifest, spec)
        : (
            await readForCleanup(
              () => loadManifest(io, manifest, spec),
              allowMissing,
            )
          )?.entries;
      if (rows) {
        retainManifestFileLocations(
          files,
          rows,
          EntryStatus.Deleted,
          workBudget,
        );
      }
    }
    for (const path of referencedFiles) {
      files.add(path);
    }
  }
  return files;
}

export async function planSnapshotFileCleanup(
  io: FileIO,
  request: SnapshotFileCleanup,
  after: TableMetadata,
): Promise<{ candidates: Set<string>; retained: Set<string> }> {
  const ids = new Set(request.snapshotIds);
  const remaining = after.snapshots ?? [];
  const retainedIds = new Set(
    remaining.map((snapshot) => snapshot['snapshot-id']),
  );
  const expired = (request.before.snapshots ?? []).filter(
    (snapshot) =>
      ids.has(snapshot['snapshot-id']) &&
      !retainedIds.has(snapshot['snapshot-id']),
  );
  const includeContent = request.level === 'all';
  const readManifests = new Set<string>();
  const retained = await retainedSnapshotFiles(
    io,
    after,
    includeContent,
    request.encryption,
    readManifests,
  );
  // A shared manifest's content is already protected by the retained snapshots.
  const candidates = await snapshotFiles(
    io,
    request.before,
    expired,
    includeContent,
    request.encryption,
    true,
    readManifests,
  );
  return { candidates, retained };
}

export async function retainedSnapshotFiles(
  io: FileIO,
  metadata: TableMetadata,
  includeContent: boolean,
  encryption?: EncryptionOptions,
  readManifests?: Set<string>,
  workBudget?: { maximum: number; count: number },
): Promise<Set<string>> {
  const { isStatisticsPath, tableStatisticsEntries } =
    await import('../metadata/statistics.js');
  const retained = await snapshotFiles(
    io,
    metadata,
    metadata.snapshots ?? [],
    includeContent,
    encryption,
    false,
    readManifests,
    workBudget,
  );
  for (const file of [
    ...tableStatisticsEntries(metadata),
    ...(metadata['partition-statistics'] ?? []),
  ]) {
    if (isStatisticsPath(file)) {
      consumeSnapshotValidationWork(workBudget);
      retained.add(file['statistics-path']);
    }
  }
  for (const entry of metadata['metadata-log'] ?? []) {
    consumeSnapshotValidationWork(workBudget);
    retained.add(entry['metadata-file']);
  }
  return retained;
}

function consumeSnapshotValidationWork(
  workBudget?: SnapshotValidationWorkBudget,
): void {
  if (!workBudget) {
    return;
  }
  workBudget.count += 1;
  if (workBudget.count > workBudget.maximum) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Snapshot validation exceeds the supported file entry limit',
    );
  }
}
