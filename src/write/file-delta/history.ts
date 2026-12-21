import { mayHaveAddedOrExistingFiles } from '../../manifests/model.js';
import {
  deleteAppliesThrough, deletePartitionMismatch, globalEqualityDelete,
} from '../../deletes/applicability.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { TableMetadata, PartitionSpec, Snapshot }
  from '../../metadata/index.js';
import type { ContentFileDescriptor, ManifestFile }
  from '../../manifests/index.js';
import { IcebergError } from '../../errors.js';
import { requireManifestPartitionSpec } from
  '../../manifests/partition-spec.js';
import {
  loadManifest,
  EntryStatus,
  colocatedDeletionFile,
  FileContent,
  ManifestContent,
  referencedPositionDeletePath,
  manifestKey,
} from '../../manifests/index.js';
import { fileIdentity } from '../index.js';
import {
  snapshotsById,
  isUnpartitioned,
  asLong,
  snapshotAncestors,
  schemaFor,
} from '../../metadata/index.js';
import { dataPruning } from '../../scan/planning/manifest-pruning.js';
import { CommitConflictError } from '../../commit/errors.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import type {
  LiveFile, RewriteFilesOptions, RowDeltaOptions,
} from './types.js';

export async function liveFiles(
  io: FileIO,
  metadata: TableMetadata,
  manifests: readonly ManifestFile[],
  specs: ReadonlyMap<number, PartitionSpec>,
  signal?: AbortSignal,
  includeLayouts = false,
): Promise<Map<string, LiveFile>> {
  const files = new Map<string, LiveFile>();
  for (const manifest of manifests) {
    signal?.throwIfAborted();
    if (!mayHaveAddedOrExistingFiles(manifest)) {
      continue;
    }
    const spec = requireManifestPartitionSpec(
      specs, manifest.partitionSpecId,
    );
    const loaded = await loadManifest(io, manifest, spec, metadata);
    const historicalLayout =
      includeLayouts && manifest.content === ManifestContent.Data
        ? loaded.historicalLayout
        : undefined;
    for (const entry of loaded.entries) {
      if (entry.status === EntryStatus.Deleted) {
        continue;
      }
      const item = {
        file: entry.file,
        specId: manifest.partitionSpecId,
        sequence: entry.dataSequenceNumber ?? 0n,
        snapshotId: entry.snapshotId,
        snapshotTimestamp: entry.snapshotTimestamp ?? null,
        ...(historicalLayout && { historicalLayout }),
      };
      files.set(fileIdentity(item.file), item);
      const vector = colocatedDeletionFile(item.file);
      if (vector) {
        files.set(fileIdentity(vector), { ...item, file: vector });
      }
    }
  }
  return files;
}

export function deleteCouldAffectRewrite(
  deletion: LiveFile,
  target: LiveFile,
  spec: PartitionSpec | undefined,
  replacementSequence: bigint,
): boolean {
  const { file } = deletion;
  const samePartition = deletePartitionMismatch(target, deletion) === undefined;
  const lastSequence = deleteAppliesThrough(file.content, deletion.sequence);
  if (file.content === FileContent.EqualityDeletes) {
    return (target.sequence <= lastSequence) !==
      (replacementSequence <= lastSequence) &&
      (samePartition || globalEqualityDelete(
        file.content, spec !== undefined && isUnpartitioned(spec),
      ));
  }
  const path = referencedPositionDeletePath(file);
  return target.sequence <= lastSequence && samePartition &&
    (path === undefined || path === target.file.path);
}

function snapshotHistoryChecks(
  operation: string | undefined,
  options: RowDeltaOptions,
  rewrites: readonly LiveFile[],
  rewriteDataSequenceNumber: bigint,
  vectorTargets: ReadonlySet<string>,
  required: ReadonlySet<string>,
) {
  const changesDeletes = operation !== 'replace' && operation !== 'append';
  const checkConflictingDeletes =
    changesDeletes && options.validateNoConflictingDeleteFiles === true;
  return {
    checkData: options.validateNoConflictingDataFiles === true &&
      operation !== 'replace' && operation !== 'delete',
    checkDeletes: checkConflictingDeletes ||
      (changesDeletes && rewrites.length > 0),
    rewriteDataSequenceNumber,
    checkRemoved: options.validateDeletedFiles === true &&
      required.size > 0 && operation !== 'replace',
    checkVectors: vectorTargets.size > 0 && operation !== 'append',
    checkConflictingDeletes,
  };
}

function selectKeyMetrics<T>(
  metrics: ReadonlyMap<number, T> | null | undefined,
  ids: readonly number[],
): Map<number, T> | null {
  if (!metrics) {
    return null;
  }
  const selected = new Map<number, T>();
  for (const id of ids) {
    const value = metrics.get(id);
    if (value !== undefined) {
      selected.set(id, value);
    }
  }
  return selected;
}

function conflictFileMetrics(
  file: ContentFileDescriptor,
): ContentFileDescriptor {
  if (file.content !== FileContent.EqualityDeletes) {
    return file;
  }
  // Payload values need not describe every row that matches the delete keys.
  const ids = file.equalityIds ?? [];
  return {
    ...file,
    valueCounts: selectKeyMetrics(file.valueCounts, ids),
    nullCounts: selectKeyMetrics(file.nullCounts, ids),
    nanCounts: selectKeyMetrics(file.nanCounts, ids),
    lowerBounds: selectKeyMetrics(file.lowerBounds, ids),
    upperBounds: selectKeyMetrics(file.upperBounds, ids),
  };
}

function validateChangedFiles(
  before: ReadonlyMap<string, LiveFile>,
  current: ReadonlyMap<string, LiveFile>,
  specs: ReadonlyMap<number, PartitionSpec>,
  pruning: ReturnType<typeof dataPruning>,
  history: string,
  checks: ReturnType<typeof snapshotHistoryChecks> & {
    required: ReadonlySet<string>;
    rewrites: readonly LiveFile[];
    rewriteDataSequenceNumber: bigint;
    vectorTargets: ReadonlySet<string>;
  },
): void {
  const {
    required, rewrites, rewriteDataSequenceNumber, vectorTargets,
    checkData, checkDeletes, checkRemoved,
    checkVectors, checkConflictingDeletes,
  } = checks;
  if (checkRemoved) {
    for (const [key, { file }] of before) {
      if (
        file.content === FileContent.Data &&
        required.has(file.path) &&
        !current.has(key)
      ) {
        throw new CommitConflictError(
          `Required data file was deleted ${history}: ${file.path}`,
        );
      }
    }
  }
  for (const [key, item] of current) {
    const prior = before.get(key);
    if (prior && prior.sequence === item.sequence) {
      continue;
    }
    const { file } = item;
    const spec = specs.get(item.specId);
    if (
      checkVectors &&
      file.format === 'PUFFIN' &&
      file.referencedDataFile != null &&
      vectorTargets.has(file.referencedDataFile)
    ) {
      throw new CommitConflictError(
        `Concurrent deletion vector for ${file.referencedDataFile}`,
      );
    }
    if (
      checkDeletes &&
      file.content !== FileContent.Data &&
      rewrites.some((target) => deleteCouldAffectRewrite(
        item, target, spec, rewriteDataSequenceNumber,
      ))
    ) {
      throw new CommitConflictError(
        `New delete file may affect rewritten data ${history}: ${file.path}`,
      );
    }
    const checkConflict = file.content === FileContent.Data
      ? checkData
      : checkConflictingDeletes;
    if (
      checkConflict && (!spec || pruning.file(conflictFileMetrics(file), spec))
    ) {
      throw new CommitConflictError(
        `Conflicting file ${history}: ${file.path}`,
      );
    }
  }
}

function shouldValidateHistory(
  table: TableMetadata,
  options: RewriteFilesOptions,
  rewrites: readonly LiveFile[],
): boolean {
  if (options.validateFromSnapshot !== undefined) {
    return true;
  }
  if (
    options.validateNoConflictingDataFiles ||
    options.validateNoConflictingDeleteFiles ||
    options.validateDeletedFiles
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'History validation requires validateFromSnapshot',
    );
  }
  const version = table['format-version'];
  return (version === 2 ||
    (version >= 3 && options.trustRewrittenRows === true)) &&
    rewrites.length > 0 &&
    options.expectedSnapshotId === undefined;
}

function validationIndex(
  ancestry: readonly Snapshot[], from: bigint | undefined,
): number {
  if (from === undefined) {
    if (ancestry.at(-1)?.['parent-snapshot-id'] != null) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot determine rewrite history. Supply the planning snapshot.',
      );
    }
    return ancestry.length;
  }
  const index = ancestry.findIndex(
    (snapshot) => snapshot['snapshot-id'] === from,
  );
  if (index < 0) {
    throw new CommitConflictError(
      'Validation snapshot is no longer an ancestor of the branch head',
    );
  }
  return index;
}

export async function validateHistory(
  io: FileIO,
  table: TableMetadata,
  head: Snapshot | undefined,
  headManifests: readonly ManifestFile[],
  specs: Map<number, PartitionSpec>,
  required: ReadonlySet<string>,
  options: RewriteFilesOptions,
  rewrites: readonly LiveFile[],
  vectorTargets: ReadonlySet<string>,
): Promise<void> {
  if (!shouldValidateHistory(table, options, rewrites)) {
    return;
  }
  const from = options.validateFromSnapshot === undefined
    ? undefined
    : asLong(options.validateFromSnapshot, 'validation snapshot ID');
  const snapshots = snapshotsById(table);
  const ancestry = [...snapshotAncestors(head, snapshots)];
  const index = validationIndex(ancestry, from);
  const pruning = dataPruning(
    table,
    schemaFor(table),
    options.conflictDetectionFilter,
    options.caseSensitive,
  );
  const checkRemovedData = options.validateDeletedFiles && required.size > 0;
  if (
    !checkRemovedData &&
    !options.validateNoConflictingDataFiles &&
    !options.validateNoConflictingDeleteFiles &&
    !rewrites.length &&
    !vectorTargets.size
  ) {
    return;
  }
  const history = from === undefined
    ? 'in branch history' : `since snapshot ${from}`;
  const rewriteDataSequenceNumber = options.dataSequenceNumber === undefined
    ? (table['last-sequence-number'] ?? 0n) + 1n
    : asLong(options.dataSequenceNumber, 'data sequence number');
  let currentManifests: readonly ManifestFile[] | undefined = headManifests;
  for (const [i, snapshot] of ancestry.slice(0, index).entries()) {
    options.signal?.throwIfAborted();
    const checks = snapshotHistoryChecks(
      snapshot.summary?.operation,
      options,
      rewrites,
      rewriteDataSequenceNumber,
      vectorTargets,
      required,
    );
    if (
      !checks.checkData && !checks.checkDeletes &&
      !checks.checkVectors && !checks.checkRemoved
    ) {
      currentManifests = undefined;
      continue;
    }
    const previous = ancestry[i + 1];
    const previousManifests = previous
      ? await loadSnapshotManifests(io, previous, table, options.encryption)
      : [];
    currentManifests ??= await loadSnapshotManifests(
      io, snapshot, table, options.encryption,
    );
    // Shared manifests contain the same live files in both snapshots.
    const beforeKeys = new Set(previousManifests.map(manifestKey));
    const currentKeys = new Set(currentManifests.map(manifestKey));
    const before = await liveFiles(
      io,
      table,
      previousManifests.filter(
        (manifest) => !currentKeys.has(manifestKey(manifest)),
      ),
      specs,
      options.signal,
    );
    const current = await liveFiles(
      io,
      table,
      currentManifests.filter(
        (manifest) => !beforeKeys.has(manifestKey(manifest)),
      ),
      specs,
      options.signal,
    );
    validateChangedFiles(before, current, specs, pruning, history, {
      ...checks,
      required,
      rewrites,
      vectorTargets,
    });
    currentManifests = previousManifests;
  }
}
