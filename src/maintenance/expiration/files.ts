import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import { isMissingFile } from '../../io/files/file-error.js';
import type {
  ManifestEntry,
  ManifestReadDescriptor,
} from '../../manifests/model.js';
import type {
  DeepReadonly,
  PartitionSpec,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';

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

interface PreloadedSnapshotManifests {
  manifests: readonly ManifestReadDescriptor[] | undefined;
  referencedFiles: Set<string>;
}

const snapshotManifestReadConcurrency = 4;

export { LocalSnapshotCleanupError } from '../../commit/errors.js';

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
  preloaded?: PreloadedSnapshotManifests,
) {
  if (preloaded) {
    for (const manifest of preloaded.manifests ?? []) {
      yield { path: manifest.path, manifest };
    }
    return;
  }
  const { inlineManifestFile, loadSnapshotManifests } = await import(
    '../../manifests/snapshot-manifests.js'
  );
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
  const modules = await snapshotFileModules();
  const files = new Set<string>();
  addSnapshotStatistics(files, table, snapshots, modules[1]);
  const specs = mutablePartitionSpecs(
    modules[4].partitionSpecsById(table),
  );

  for (
    let offset = 0;
    offset < snapshots.length;
    offset += snapshotManifestReadConcurrency
  ) {
    const batch = snapshots.slice(
      offset,
      offset + snapshotManifestReadConcurrency,
    );
    const loaded = await Promise.all(batch.map((snapshot) =>
      preloadSnapshot(io, table, snapshot, allowMissing, encryption, modules)
    ));
    for (let index = 0; index < batch.length; index += 1) {
      const snapshot = batch[index];
      const result = loaded[index];
      if (!snapshot || !result) {
        continue;
      }
      if (!result.ok) {
        throw result.error;
      }
      await addSnapshotFiles(
        files,
        io,
        table,
        snapshot,
        includeContent,
        allowMissing,
        encryption,
        readManifests,
        workBudget,
        modules,
        specs,
        result.preloaded,
      );
    }
  }
  return files;
}

async function snapshotFileModules() {
  return await Promise.all([
    import('../../manifests/wire.js'),
    import('../../metadata/metrics/statistics.js'),
    import('../../manifests/model.js'),
    import('../../manifests/read-manifest.js'),
    import('../../metadata/partitioning/layout.js'),
    import('../../manifests/avro/read-entries.js'),
    import('../../manifests/snapshot-manifests.js'),
  ]);
}

type SnapshotFileModules = Awaited<ReturnType<typeof snapshotFileModules>>;

type SnapshotPartitionSpec = PartitionSpec | DeepReadonly<PartitionSpec>;

function mutablePartitionSpecs(
  specs: ReadonlyMap<number, SnapshotPartitionSpec>,
): Map<number, PartitionSpec> {
  return new Map([...specs].map(([id, spec]) => [
    id,
    {
      'spec-id': spec['spec-id'],
      fields: spec.fields.map((field) => ({ ...field })),
    },
  ]));
}

function addSnapshotStatistics(
  files: Set<string>,
  table: TableMetadata,
  snapshots: Snapshot[],
  statistics: SnapshotFileModules[1],
): void {
  const ids = new Set(snapshots.map((snapshot) => snapshot['snapshot-id']));
  for (const file of [
    ...statistics.tableStatisticsEntries(table),
    ...(table['partition-statistics'] ?? []),
  ]) {
    const id = statistics.statisticsSnapshotId(file);
    if (id !== undefined && ids.has(id) && statistics.isStatisticsPath(file)) {
      files.add(file['statistics-path']);
    }
  }
}

type SnapshotPreloadResult =
  | { ok: true; preloaded: PreloadedSnapshotManifests | undefined }
  | { ok: false; error: unknown };

async function preloadSnapshot(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  allowMissing: boolean,
  encryption: EncryptionOptions | undefined,
  modules: SnapshotFileModules,
): Promise<SnapshotPreloadResult> {
  if (!snapshot['root-manifest'] && !snapshot['manifest-list'] &&
    snapshot['key-id'] === undefined) {
    return { ok: true, preloaded: undefined };
  }
  const referencedFiles = new Set<string>();
  try {
    return {
      ok: true,
      preloaded: {
        manifests: await readForCleanup(
          () => modules[6].loadSnapshotManifests(
            io, snapshot, table, encryption, undefined, referencedFiles,
          ),
          allowMissing,
        ),
        referencedFiles,
      },
    };
  } catch (error) {
    return { ok: false, error };
  }
}

async function addSnapshotFiles(
  files: Set<string>,
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  includeContent: boolean,
  allowMissing: boolean,
  encryption: EncryptionOptions | undefined,
  readManifests: Set<string>,
  workBudget: SnapshotValidationWorkBudget | undefined,
  modules: SnapshotFileModules,
  specs: Map<number, PartitionSpec>,
  preloaded: PreloadedSnapshotManifests | undefined,
): Promise<void> {
  const referencedFiles = preloaded?.referencedFiles ?? new Set<string>();
  if (snapshot['manifest-list']) {
    files.add(snapshot['manifest-list']);
  }
  if (snapshot['root-manifest']) {
    files.add(snapshot['root-manifest']);
  }
  for await (
    const { path, manifest, bytes: inlineBytes } of cleanupManifests(
      io,
      table,
      snapshot,
      allowMissing,
      readManifests,
      encryption,
      referencedFiles,
      preloaded,
    )
  ) {
    consumeSnapshotValidationWork(workBudget);
    files.add(path);
    for (const location of manifest?.columnFilePaths ?? []) {
      files.add(location);
    }
    if (
      !includeContent || !manifest ||
      !modules[2].mayHaveAddedOrExistingFiles(manifest)
    ) {
      continue;
    }
    const key = modules[2].manifestKey(manifest);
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
    const rows = inlineBytes
      ? modules[5].readManifest(inlineBytes, manifest, spec)
      : (
          await readForCleanup(
            () => modules[3].loadManifest(io, manifest, spec),
            allowMissing,
          )
        )?.entries;
    if (rows) {
      readManifests.add(key);
      retainManifestFileLocations(
        files,
        rows,
        modules[0].EntryStatus.Deleted,
        workBudget,
      );
    }
  }
  for (const path of referencedFiles) {
    files.add(path);
  }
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
  options: { allowMissing?: boolean } = {},
): Promise<Set<string>> {
  const { isStatisticsPath, tableStatisticsEntries } =
    await import('../../metadata/metrics/statistics.js');
  const retained = await snapshotFiles(
    io,
    metadata,
    metadata.snapshots ?? [],
    includeContent,
    encryption,
    options.allowMissing === true,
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
