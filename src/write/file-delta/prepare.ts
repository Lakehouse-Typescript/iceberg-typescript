import type { LocalImports } from '../../table/local/imports.js';
import { mainBranch } from '../../metadata/schema/values.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { Snapshot, TableMetadata } from '../../metadata/index.js';
import type { PreparedChange, ContentGroup } from '../index.js';
import {
  assertWritableMetadata,
  fileChangeSummary,
  appendSummary,
} from '../index.js';
import {
  asLong,
  partitionSpecsById,
} from '../../metadata/index.js';
import { matchesExpectedSnapshot, writeBranchSnapshot }
  from '../../metadata/snapshot/index.js';
import { IcebergError } from '../../errors.js';
import { CommitConflictError } from '../../commit/errors.js';
import { assertExternalDataFilesAllowed } from '../../orc/table-encryption.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import {
  FileContent,
  fileIdentity,
} from '../../manifests/model.js';
import { resolveExternalFileLocation } from '../append/locations.js';
import type {
  ContentFileDescriptor,
  ManifestFile,
} from '../../manifests/index.js';
import {
  prepareFileAppend,
  collectDataFiles,
} from '../append/file-import.js';
import type {
  DeleteFileDescriptor,
  DeleteFileReference,
  FileDelta,
  RewriteFilesOptions,
  LiveFile,
} from './types.js';
import { liveFiles, validateHistory } from './history.js';
import { validateRewrittenLineage } from './lineage.js';
import { appendDeleteFiles } from './delete-additions.js';
import type { DataFileDescriptor } from '../append/types.js';

export async function prepareFileDelta(
  io: FileIO,
  table: TableMetadata,
  delta: FileDelta,
  options: RewriteFilesOptions,
  rewrite: boolean,
  imports?: LocalImports,
): Promise<PreparedChange | undefined> {
  const branch = options.branch ?? mainBranch;
  const signal = options.signal;
  const parent = fileDeltaParent(table, options, branch, signal);
  const addData = delta.addDataFiles ?? [];
  const addDeletes = delta.addDeleteFiles ?? [];
  const removeData = delta.removeDataFiles ?? [];
  const removeDeletes = delta.removeDeleteFiles ?? [];
  if (
    !addData.length &&
    !addDeletes.length &&
    !removeData.length &&
    !removeDeletes.length
  ) {
    return;
  }
  validateDeltaInputs(
    table, addData, addDeletes, removeData, removeDeletes, rewrite,
  );
  const sequence = fileDeltaSequence(table, options);
  const importPositions = addDeletes.some(
    ({ content, format }) =>
      content === FileContent.PositionDeletes && format !== 'PUFFIN',
  );

  const { specs, prior, live, data } = await loadDeltaFiles(
    io, table, parent, options, signal, importPositions,
  );
  const { required, rewrites, removed } = await removeDataFiles(
    io, live, data, removeData, options, rewrite,
  );
  const vectorTargets = await vectorTargetsForHistory(io, addDeletes, options);
  await validateHistory(
    io,
    table,
    parent,
    prior,
    specs,
    required,
    options,
    rewrites,
    vectorTargets,
  );
  await removeDeleteFiles(io, live, removed, removeDeletes);
  const explicitlyRemovedDeletes = [...removed.values()].filter(
    (file) => file.content !== FileContent.Data,
  );
  const additions = addData.length
    ? await prepareFileAppend(
        io,
        table,
        parent,
        await collectDataFiles(table, addData, signal),
        options,
        { preserveLineage: rewrite, imports },
      )
    : undefined;
  if (rewrite && table['format-version'] >= 3 && additions) {
    await validateRewrittenLineage(
      io, table, rewrites, additions.additions, options,
    );
  }
  const groups: ContentGroup[] = additions?.groups ?? [];
  const newFiles = registerAddedDataFiles(table, groups, data, sequence);
  if (imports) {
    for (const file of addDeletes) {
      await imports.capture(await resolveExternalFileLocation(io, file.path));
    }
  }
  const { deleteGroups, vectors, addedDeletes, coveredVectors } =
    await appendDeleteFiles(
      io, table, addDeletes, options,
      { rewrite, specs, live, data, removed, newFiles, signal },
    );
  const removals = [...removed.values()];
  validateRemovedVectors(removals, data, vectors);
  const dataFiles = additions?.additions ?? [];
  const summary = fileDeltaSummary(
    dataFiles, removals, addedDeletes, addData, addDeletes, removeDeletes,
    rewrite,
  );
  return preparedFileDelta({
    table,
    options,
    rewrite,
    addData,
    addDeletes,
    removeDeletes,
    groups,
    deleteGroups,
    removals,
    prior,
    summary,
    rewrites,
    sequence,
    explicitlyRemovedDeletes,
    coveredVectors,
    data,
  });
}

function preparedFileDelta(input: {
  table: TableMetadata;
  options: RewriteFilesOptions;
  rewrite: boolean;
  addData: readonly DataFileDescriptor[];
  addDeletes: readonly DeleteFileDescriptor[];
  removeDeletes: readonly DeleteFileReference[];
  groups: ContentGroup[];
  deleteGroups: Map<string, ContentGroup>;
  removals: ContentFileDescriptor[];
  prior: ManifestFile[];
  summary: Record<string, string>;
  rewrites: LiveFile[];
  sequence: bigint | undefined;
  explicitlyRemovedDeletes: ContentFileDescriptor[];
  coveredVectors: ReadonlySet<string>;
  data: ReadonlyMap<string, LiveFile>;
}): PreparedChange {
  const {
    table,
    options,
    rewrite,
    addData,
    addDeletes,
    removeDeletes,
    groups,
    deleteGroups,
    removals,
    prior,
    summary,
    rewrites,
    sequence,
    explicitlyRemovedDeletes,
    coveredVectors,
    data,
  } = input;
  const validateNewlyVisibleRows = explicitlyRemovedDeletes.some((file) =>
    !coveredVectors.has(fileIdentity(file)) &&
    (!file.colocated || data.has(file.referencedDataFile ?? '')),
  );
  return {
    groups: [...groups, ...deleteGroups.values()],
    removed: removals,
    prior,
    created: [],
    summary,
    ...(rewrite && table['format-version'] >= 2 &&
      options.trustRewrittenRows !== true && {
        verifyRewriteRows: addDeletes.length || removeDeletes.length
          ? 'all-files' : 'changed-files',
      }),
    ...(rewrite && { validateReplacedRows: true }),
    ...(rewrite && addData.length > 0 && {
      conflictScope: {
        rewriteTargets: rewrites,
        rewriteDataSequenceNumber: sequence ??
          (table['last-sequence-number'] ?? 0n) + 1n,
      },
    }),
    ...(validateNewlyVisibleRows && { validateNewlyVisibleRows: true }),
  };
}

function fileDeltaParent(
  table: TableMetadata,
  options: RewriteFilesOptions,
  branch: string,
  signal: AbortSignal | undefined,
): Snapshot | undefined {
  signal?.throwIfAborted();
  assertWritableMetadata(table, options.encryption);
  const parent = writeBranchSnapshot(table, branch);
  if (!matchesExpectedSnapshot(
    parent, options.expectedSnapshotId, 'expected snapshot ID',
  )) {
    throw new CommitConflictError('File commit branch head changed');
  }
  return parent;
}

function validateDeltaInputs(
  table: TableMetadata,
  addData: readonly DataFileDescriptor[],
  addDeletes: readonly DeleteFileDescriptor[],
  removeData: readonly string[],
  removeDeletes: readonly DeleteFileReference[],
  rewrite: boolean,
): void {
  if (
    addData.some(
      (file) =>
        file.deletionVector !== undefined || file.columnFiles !== undefined,
    )
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Imported data files must declare deletion vectors separately ' +
        'and omit column-file overlays',
    );
  }
  if (addData.length || addDeletes.length) {
    assertExternalDataFilesAllowed(table);
  }
  if (rewrite && !(removeData.length || removeDeletes.length)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'A file rewrite must remove existing files',
    );
  }
}

function fileDeltaSequence(
  table: TableMetadata,
  options: RewriteFilesOptions,
): bigint | undefined {
  const sequence =
    options.dataSequenceNumber === undefined
      ? undefined
      : asLong(options.dataSequenceNumber, 'data sequence number');
  if (
    sequence !== undefined &&
    (table['format-version'] < 2 ||
      sequence < 0n ||
      sequence > (table['last-sequence-number'] ?? 0n) + 1n)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid rewrite data sequence number',
    );
  }
  return sequence;
}

async function loadDeltaFiles(
  io: FileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  options: RewriteFilesOptions,
  signal: AbortSignal | undefined,
  includeLayouts: boolean,
) {
  const specs = partitionSpecsById(table);
  const prior = parent
    ? await loadSnapshotManifests(io, parent, table, options.encryption)
    : [];
  const live = await liveFiles(io, table, prior, specs, signal, includeLayouts);
  const data = new Map(
    [...live.values()]
      .filter(({ file }) => file.content === FileContent.Data)
      .map((item) => [item.file.path, item]),
  );
  return { specs, prior, live, data };
}

async function removeDataFiles(
  io: FileIO,
  live: ReadonlyMap<string, LiveFile>,
  data: Map<string, LiveFile>,
  removeData: readonly string[],
  options: RewriteFilesOptions,
  rewrite: boolean,
) {
  const required = new Set<string>();
  const rewrites: LiveFile[] = [];
  for (const input of [
    ...removeData,
    ...(options.validateDataFilesExist ?? []),
  ]) {
    const path = await resolveExternalFileLocation(io, input);
    const item = data.get(path);
    if (!item) {
      throw new CommitConflictError(`Required data file is not live: ${path}`);
    }
    required.add(path);
  }
  const removed = new Map<string, ContentFileDescriptor>();
  const removedPaths = new Set<string>();
  for (const input of removeData) {
    const path = await resolveExternalFileLocation(io, input);
    const item = data.get(path);
    if (!item) {
      throw new CommitConflictError(`Required data file is not live: ${path}`);
    }
    if (rewrite) {
      rewrites.push(item);
    }
    removed.set(fileIdentity(item.file), item.file);
    data.delete(path);
    removedPaths.add(path);
  }
  if (removedPaths.size) {
    for (const [id, { file }] of live) {
      if (
        file.format === 'PUFFIN' &&
        file.referencedDataFile != null &&
        removedPaths.has(file.referencedDataFile)
      ) {
        removed.set(id, file);
      }
    }
  }
  return { required, rewrites, removed };
}

async function vectorTargetsForHistory(
  io: FileIO,
  addDeletes: readonly DeleteFileDescriptor[],
  options: RewriteFilesOptions,
): Promise<Set<string>> {
  const vectorTargets = new Set<string>();
  if (options.validateFromSnapshot !== undefined) {
    for (const file of addDeletes) {
      if (file.format === 'PUFFIN') {
        vectorTargets.add(
          await resolveExternalFileLocation(io, file.referencedDataFile),
        );
      }
    }
  }
  return vectorTargets;
}

async function removeDeleteFiles(
  io: FileIO,
  live: ReadonlyMap<string, LiveFile>,
  removed: Map<string, ContentFileDescriptor>,
  removeDeletes: readonly DeleteFileReference[],
): Promise<void> {
  for (const reference of removeDeletes) {
    const path = await resolveExternalFileLocation(
      io,
      typeof reference === 'string' ? reference : reference.path,
    );
    const item =
      typeof reference === 'string'
        ? [...live.values()].filter(
            ({ file }) =>
              file.path === path && file.content !== FileContent.Data,
          )
        : [
            live.get(
              JSON.stringify([
                path,
                String(asLong(reference.contentOffset, 'delete blob offset')),
              ]),
            ),
          ].filter(
            (candidate) =>
              candidate !== undefined &&
              candidate.file.content !== FileContent.Data,
          );
    if (item.length !== 1 || !item[0]) {
      throw new CommitConflictError(
        `Delete file is missing or its blob offset is ambiguous: ${path}`,
      );
    }
    const { file } = item[0];
    removed.set(fileIdentity(file), file);
  }
}

function registerAddedDataFiles(
  table: TableMetadata,
  groups: readonly ContentGroup[],
  data: Map<string, LiveFile>,
  sequence: bigint | undefined,
): Set<ContentFileDescriptor> {
  const newFiles = new Set<ContentFileDescriptor>();
  for (const group of groups) {
    if (sequence !== undefined) {
      group.dataSequenceNumber = sequence;
    }
    for (const file of group.files) {
      data.set(file.path, {
        file,
        specId: group.spec['spec-id'],
        sequence: sequence ?? (table['last-sequence-number'] ?? 0n) + 1n,
      });
      newFiles.add(file);
    }
  }
  return newFiles;
}

function validateRemovedVectors(
  removals: readonly ContentFileDescriptor[],
  data: ReadonlyMap<string, LiveFile>,
  vectors: ReadonlySet<string>,
): void {
  for (const file of removals) {
    const target = file.referencedDataFile;
    if (file.colocated && target && data.has(target) && !vectors.has(target)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'A standalone v4 deletion vector removal must supply its replacement',
      );
    }
  }
}

function fileDeltaSummary(
  dataFiles: ContentFileDescriptor[],
  removals: ContentFileDescriptor[],
  addedDeletes: readonly ContentFileDescriptor[],
  addData: readonly DataFileDescriptor[],
  addDeletes: readonly DeleteFileDescriptor[],
  removeDeletes: readonly DeleteFileReference[],
  rewrite: boolean,
): Record<string, string> {
  let summary: Record<string, string>;
  if (rewrite) {
    summary = fileChangeSummary(dataFiles, removals, 'replace');
  } else if (!removals.length && !addDeletes.length) {
    summary = appendSummary(dataFiles);
  } else {
    summary = fileChangeSummary(
      dataFiles,
      removals,
      addData.length || removeDeletes.length ? 'overwrite' : 'delete',
    );
  }
  if (addDeletes.length) {
    const positions = addedDeletes.filter(
      (file) => file.content === FileContent.PositionDeletes,
    );
    const equality = addedDeletes.filter(
      (file) => file.content === FileContent.EqualityDeletes,
    );
    const vectors = positions.filter((file) => file.format === 'PUFFIN').length;
    Object.assign(summary, {
      'added-delete-files': String(addDeletes.length),
      'added-position-delete-files': String(positions.length - vectors),
      ...(vectors > 0 && { 'added-dvs': String(vectors) }),
      'added-equality-delete-files': String(equality.length),
      'added-position-deletes': String(
        positions.reduce((count, file) => count + file.recordCount, 0n),
      ),
      'added-equality-deletes': String(
        equality.reduce((count, file) => count + file.recordCount, 0n),
      ),
      'added-files-size': String(
        [...dataFiles, ...addedDeletes].reduce(
          (size, file) => size + (file.contentSize ?? file.fileSize),
          0n,
        ),
      ),
    });
  }
  return summary;
}
