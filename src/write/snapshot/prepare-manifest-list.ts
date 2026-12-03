import {
  MIN_MANIFESTS_TO_MERGE, MANIFEST_MERGE_ENABLED,
  DEFAULT_MIN_MANIFESTS_TO_MERGE,
} from '../../table/properties.js';
import {
  ManifestContent,
  manifestContentForFile,
} from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import type { PrewrittenManifest } from '../append/index.js';
import type { EncryptionOptions, EncryptionWriter }
  from '../../encryption/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import { fileReadSignal, readSignalSource } from '../../io/files/file-io.js';
import { ByteBudgetCache } from '../../io/read/byte-budget-cache.js';
import { checkUnassignedFileLineage }
  from '../../io/checks/data-file-lineage.js';
import { manifestTargetSize } from '../../maintenance/manifests/merge.js';
import {
  EntryStatus, loadManifest, manifestKey,
} from '../../manifests/index.js';
import type {
  ContentFileDescriptor,
  LoadedManifest,
  ManifestEntry,
  ManifestFile,
} from '../../manifests/index.js';
import { asLong, propertyInt, partitionSpecsById }
  from '../../metadata/index.js';
import type { PartitionSpec, Snapshot, TableMetadata }
  from '../../metadata/index.js';
import type { ManifestRewrite } from '../../maintenance/manifests/rewrite.js';
import {
  loadSnapshotManifests,
  readSnapshotManifestList,
} from '../../manifests/snapshot-manifests.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import { mergeSmallManifests } from './manifests/merge.js';
import { ManifestStager } from './manifests/stager.js';
import { fileIdentity } from '../index.js';
import type { ContentGroup } from '../index.js';

interface ManifestFileChanges {
  groups: ContentGroup[];
  prior: ManifestFile[];
  removed: ContentFileDescriptor[];
  packRewrittenManifests?: true;
}

type ManifestChange =
  | (ManifestFileChanges & { kind: 'files' })
  | (ManifestFileChanges & {
      kind: 'import';
      imported: readonly PrewrittenManifest[];
    })
  | { kind: 'rewrite'; rewrite: ManifestRewrite };

export interface SnapshotManifestInput {
  io: FileIO;
  table: TableMetadata;
  root: string;
  snapshotId: bigint;
  sequence: bigint;
  encryption: EncryptionWriter | undefined;
  loaded?: ReadonlyMap<string, LoadedManifest> | undefined;
  transformResolver?: TransformResolver | undefined;
  onManifest?: ((path: string, entries: ManifestEntry[]) => void) | undefined;
  change: ManifestChange;
}

/**
 * Builds the manifests of a new snapshot: manifests for added files, rewrites
 * of prior manifests that
 * list removed files, and merges of small manifests when
 * `commit.manifest-merge.enabled` allows it.
 * New manifests are encoded but not written. The caller writes `staged` before
 * publishing the snapshot.
 */
export async function prepareSnapshotManifests(
  input: SnapshotManifestInput,
): Promise<{
  manifests: ManifestFile[];
  staged: { path: string; bytes: Uint8Array }[];
  summary?: Record<string, string>;
}> {
  const { table, snapshotId, loaded, change } = input;
  const previewWriter =
    table['format-version'] === 4
      ? (await import('../../manifests/compat/java-preview.js'))
        .encodeJavaPreviewParquetManifest
      : undefined;
  const stager = new ManifestStager(input, previewWriter);
  if (change.kind === 'rewrite') {
    const { rewrite } = change;
    const manifests: ManifestFile[] = [];
    for (const { spec, content, entries, historicalLayout } of rewrite.groups) {
      manifests.push(...stager.stage(
        spec,
        content,
        await stager.fileSequences.recover(entries),
        rewrite.targetSizeBytes,
        historicalLayout,
      ));
    }
    return stager.finish([...manifests, ...rewrite.kept]);
  }
  const { groups, prior, removed, packRewrittenManifests } = change;
  const imported = change.kind === 'import' ? change.imported : undefined;
  const targetSize = manifestTargetSize(table);
  const mergeEnabled =
    (
      table.properties?.[MANIFEST_MERGE_ENABLED] ?? 'true'
    ).toLowerCase() === 'true';
  const minimumCount = mergeEnabled
    ? propertyInt(
        table, MIN_MANIFESTS_TO_MERGE, DEFAULT_MIN_MANIFESTS_TO_MERGE,
      )
    : 0;
  const manifests =
    imported?.flatMap((manifest) => stager.importManifest(manifest)) ?? [];
  manifests.push(
    ...groups.flatMap(
      ({ spec, content, files, dataSequenceNumber, historicalLayout }) => {
        const entries = files.map<ManifestEntry>((file) => {
          stager.recordChangedPartition(spec, file, true, historicalLayout);
          return {
            status: EntryStatus.Added,
            snapshotId,
            dataSequenceNumber: dataSequenceNumber ?? null,
            fileSequenceNumber: null,
            file,
          };
        });
        return stager.stage(
          spec,
          content,
          entries,
          targetSize,
          historicalLayout,
        );
      },
    ),
  );
  if (removed.length) {
    manifests.push(
      ...(await withRemovedFiles(
        stager,
        prior,
        removed,
        snapshotId,
        loaded,
        mergeEnabled && packRewrittenManifests ? targetSize : undefined,
      )),
    );
  } else {
    manifests.push(...prior);
  }
  const merged =
    mergeEnabled && !imported?.length && manifests.length > 1
      ? await mergeSmallManifests(
          stager,
          manifests,
          snapshotId,
          targetSize,
          minimumCount,
          table['format-version'] === 2,
        )
      : manifests;
  const originalPaths =
    merged !== manifests && merged.length === manifests.length
      ? new Set(manifests.map((manifest) => manifest.path))
      : undefined;
  const result = await stager.finish(
    originalPaths &&
      merged.every((manifest) => originalPaths.has(manifest.path))
      ? manifests
      : merged,
  );
  const created = result.manifests.reduce(
    (count, manifest) => count + Number(manifest.snapshotId === snapshotId),
    0,
  );
  const kept = result.manifests.length - created;
  return {
    ...result,
    summary: {
      ...stager.partitionSummary(),
      'manifests-created': String(created),
      'manifests-kept': String(kept),
      'manifests-replaced': String(prior.length - kept),
    },
  };
}

/**
 * Carries prior manifests into the new snapshot. Manifests that list removed
 * files are rewritten with those
 * entries marked deleted. When the caller loaded manifests, only those can
 * contain removed files.
 */
async function withRemovedFiles(
  stager: ManifestStager,
  prior: readonly ManifestFile[],
  removed: readonly ContentFileDescriptor[],
  snapshotId: bigint,
  loaded: ReadonlyMap<string, LoadedManifest> | undefined,
  packTarget?: bigint,
): Promise<ManifestFile[]> {
  const removedIds = new Set(removed.map(fileIdentity));
  const affectedContent = new Set(
    removed.map((file) => manifestContentForFile(file.content)),
  );
  const manifests: ManifestFile[] = [];
  let pending:
    | {
        spec: PartitionSpec;
        content: ManifestContent;
        entries: ManifestEntry[];
        sourceBytes: bigint;
        combined: boolean;
      }
    | undefined;
  const flush = (): void => {
    if (!pending) {
      return;
    }
    manifests.push(
      ...stager.stage(
        pending.spec,
        pending.content,
        pending.entries,
        pending.combined ? packTarget : undefined,
      ),
    );
    pending = undefined;
  };
  for (const manifest of prior) {
    if (
      !affectedContent.has(manifest.content) ||
      (loaded && !loaded.has(manifest.path))
    ) {
      flush();
      manifests.push(manifest);
      continue;
    }
    const spec = stager.spec(manifest.partitionSpecId);
    const original = await stager.readEntries(manifest, spec);
    const live = original.entries.filter((entry) =>
      entry.status !== EntryStatus.Deleted,
    );
    const changed = live.some((entry) =>
      removedIds.has(fileIdentity(entry.file)),
    );
    const entries = changed
      ? (await stager.fileSequences.recover(live)).map((entry) => {
        if (removedIds.has(fileIdentity(entry.file))) {
          stager.recordChangedPartition(
            spec,
            entry.file,
            false,
            original.historicalLayout,
          );
          return { ...entry, status: EntryStatus.Deleted, snapshotId };
        }
        return { ...entry, status: EntryStatus.Existing };
      }) : [];
    const layout = changed ? original.historicalLayout : undefined;
    // Pack adjacent fully replaced manifests. Keep live manifests in their
    // original order.
    if (
      packTarget !== undefined &&
      changed &&
      !layout &&
      entries.every((entry) => entry.status === EntryStatus.Deleted)
    ) {
      if (
        pending &&
        (pending.spec !== spec ||
          pending.content !== manifest.content ||
          pending.sourceBytes + manifest.length > packTarget)
      ) {
        flush();
      }
      if (pending) {
        for (const entry of entries) {
          pending.entries.push(entry);
        }
        pending.sourceBytes += manifest.length;
        pending.combined = true;
      } else {
        pending = {
          spec,
          content: manifest.content,
          entries,
          sourceBytes: manifest.length,
          combined: false,
        };
      }
    } else {
      flush();
      if (changed) {
        manifests.push(
          ...stager.stage(spec, manifest.content, entries, undefined, layout),
        );
      } else {
        manifests.push(manifest);
      }
    }
  }
  flush();
  return manifests;
}

const legacyLineageChecks = new WeakMap<FileIO, {
  read: FileIO['read'];
  entries: ByteBudgetCache<{ bytes: number }>;
}>();

async function checkLegacyLineage(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  encryption: EncryptionOptions | undefined,
): Promise<void> {
  const path = snapshot['manifest-list'];
  if (path === undefined) {
    return;
  }
  if (snapshot['key-id'] !== undefined) {
    await readSnapshotManifestList(io, snapshot, table, encryption);
    return;
  }
  fileReadSignal(io)?.throwIfAborted();
  const source = readSignalSource(io);
  let cache = legacyLineageChecks.get(source);
  if (cache?.read !== source.read) {
    cache = { read: source.read, entries: new ByteBudgetCache(2 << 20, 8192) };
    legacyLineageChecks.set(source, cache);
  }
  const key = JSON.stringify([
    table['table-uuid'], table['format-version'], path,
    snapshot['snapshot-id'].toString(),
    snapshot['sequence-number']?.toString(), snapshot['added-rows']?.toString(),
  ]);
  if (!cache.entries.get(key)) {
    await readSnapshotManifestList(io, snapshot, table, encryption);
    fileReadSignal(io)?.throwIfAborted();
    cache.entries.set(key, { bytes: 2 * key.length }, { ifFits: true });
  }
}

/**
 * Confirms that lineage-free snapshots predate v3 and checks retained file
 * ranges when an advertised allocation could cross next-row-id.
 */
export async function checkRowIdAllocation(
  io: FileIO,
  table: TableMetadata,
  encryption: EncryptionOptions | undefined,
): Promise<void> {
  const next = table['next-row-id'];
  if (table['format-version'] < 3 || next === undefined) {
    return;
  }
  let specs: Map<number, PartitionSpec> | undefined;
  let checked: Set<string> | undefined;
  for (const snapshot of table.snapshots ?? []) {
    const first = snapshot['first-row-id'];
    const added = snapshot['added-rows'];
    if (first === undefined) {
      await checkLegacyLineage(io, table, snapshot, encryption);
      continue;
    }
    // Added rows are an upper bound. The stored file ranges determine whether
    // it is safe to write.
    if (added !== undefined && first + added <= next) {
      continue;
    }
    specs ??= partitionSpecsById(table);
    checked ??= new Set();
    for (const manifest of await loadSnapshotManifests(
      io,
      snapshot,
      table,
      encryption,
    )) {
      if (manifest.content !== ManifestContent.Data) {
        continue;
      }
      const key = JSON.stringify([
        manifestKey(manifest),
        manifest.partitionSpecId,
        manifest.firstRowId?.toString(),
      ]);
      if (checked.has(key)) {
        continue;
      }
      const spec = specs.get(manifest.partitionSpecId);
      if (!spec) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Missing partition spec ${manifest.partitionSpecId}`,
        );
      }
      for (const { status, file } of (await loadManifest(io, manifest, spec))
        .entries) {
        if (
          status === EntryStatus.Deleted ||
          file.firstRowId == null ||
          file.recordCount === 0n
        ) {
          continue;
        }
        const end = asLong(
          file.firstRowId + file.recordCount,
          'end of assigned row ID range',
        );
        if (end > next) {
          throw new IcebergError(
            'INVALID_METADATA',
            `next-row-id ${next} overlaps assigned row IDs in ${file.path}`,
          );
        }
      }
      checked.add(key);
    }
  }
}

export async function finalizeManifestListEntries(
  io: FileIO,
  table: TableMetadata,
  snapshotId: bigint,
  manifests: ManifestFile[],
  encryption: EncryptionOptions | undefined,
): Promise<{ manifests: ManifestFile[]; nextRowId: bigint | undefined }> {
  if (table['format-version'] === 1) {
    return { manifests, nextRowId: undefined };
  }
  const specs = partitionSpecsById(table);
  let nextRowId = table['next-row-id'];
  let finished: ManifestFile[] | undefined;
  for (const [index, original] of manifests.entries()) {
    const advertised = [
      original.existingFilesCount,
      original.addedFilesCount,
      original.deletedFilesCount,
      original.existingRowsCount,
      original.addedRowsCount,
      original.deletedRowsCount,
    ];
    const assignRowId =
      nextRowId !== undefined &&
      original.content === ManifestContent.Data &&
      original.firstRowId === null;
    // Verify retained legacy files before allocating their first row IDs.
    const adopting =
      assignRowId && original.snapshotId !== snapshotId;
    const completeCounts = adopting || advertised.includes(null);
    if (!assignRowId && !completeCounts) {
      continue;
    }
    // A rebased row change can reuse these manifests on its next attempt.
    const manifest = { ...original };
    (finished ??= manifests.slice())[index] = manifest;
    if (completeCounts) {
      const spec = specs.get(manifest.partitionSpecId);
      if (!spec) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Missing partition spec ${manifest.partitionSpecId}`,
        );
      }
      const counts: [number, number, number] = [0, 0, 0];
      const rows: [bigint, bigint, bigint] = [0n, 0n, 0n];
      for (const { file, status } of (await loadManifest(io, manifest, spec))
        .entries) {
        if (
          adopting && status !== EntryStatus.Deleted && file.firstRowId == null
        ) {
          await checkUnassignedFileLineage(io, file, encryption);
        }
        counts[status]++;
        rows[status] += file.recordCount;
      }
      const observed = [...counts, ...rows];
      if (
        adopting &&
        advertised.some((value, i) => value !== null && value !== observed[i])
      ) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Manifest counts do not match entries for row ID allocation: ${
            manifest.path}`,
        );
      }
      [
        manifest.existingFilesCount,
        manifest.addedFilesCount,
        manifest.deletedFilesCount,
      ] = counts;
      [
        manifest.existingRowsCount,
        manifest.addedRowsCount,
        manifest.deletedRowsCount,
      ] = rows;
    }
    if (assignRowId && nextRowId !== undefined) {
      if (
        manifest.addedRowsCount == null || manifest.existingRowsCount == null
      ) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Missing row counts in manifest ${manifest.path}`,
        );
      }
      manifest.firstRowId = nextRowId;
      nextRowId = asLong(
        nextRowId + manifest.addedRowsCount + manifest.existingRowsCount,
        'next row ID',
      );
    }
  }
  return { manifests: finished ?? manifests, nextRowId };
}
