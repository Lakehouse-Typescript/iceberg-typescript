import { randomUuid } from '../../runtime/random.js';
import { mainBranch } from '../../metadata/schema/values.js';
import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import { compactionOrder } from './order.js';
import type { CompactionClustering } from './order.js';
import {
  withReadSignal,
  type FileIO,
  type WritableFileIO,
} from '../../io/files/file-io.js';
import { CommitConflictError, PartialCompactionError }
  from '../../commit/errors.js';
import type { CompactionState } from '../../commit/errors.js';
import {
  hasPartitionSources,
  referencedPositionDeletePath,
} from '../../manifests/index.js';
import {
  partitionSpecsById,
  asLong,
  schemaFor,
  selectSnapshot,
  specsFor,
  storedSnapshotRef,
} from '../../metadata/index.js';
import type { DeepReadonly, LongLike, PartitionSpec, TableMetadata }
  from '../../metadata/index.js';
import type { OrcKeyOptions } from '../../orc/read/encryption.js';
import type { Predicate } from '../../predicate/index.js';
import { fileRewritePlanner } from '../files/rewrite-groups.js';
import type {
  FileRewriteGroup,
  FileRewriteSelection,
} from '../files/rewrite-groups.js';
import { targetFileSize } from '../../write/rolling-writer.js';
import { dataPruning } from '../../scan/planning/manifest-pruning.js';
import { planFiles } from '../../scan/planning/file-plans.js';
import type { FileScanTask } from '../../scan/planning/index.js';
import { partitionKey } from '../../values/index.js';
import {
  assertWritableMetadata,
  defaultPartitionSpec,
  fileChangeSummary,
  unusedDeletesAfterRemovingFiles,
} from '../../write/index.js';
import type { AppendOptions, PreparedChange } from '../../write/index.js';
import type { DataFileDescriptor } from '../../write/append/index.js';
import type { DeleteFileReference } from '../../write/file-delta/index.js';
import { writeCompactionGroups } from './writer.js';

export type { CompactionClustering } from './order.js';

export interface CompactionSelection extends FileRewriteSelection {
  where?: Predicate;
  deleteFileThreshold?: number;
  deleteRatioThreshold?: number;
}

interface CompactionLayoutOptions {
  /** Use an existing partition spec. Defaults to the table's current spec. */
  outputSpecId?: number;
  /** Override the table's target file size for this compaction. */
  targetFileSizeBytes?: LongLike;
  /** Sort each rewrite group in memory before writing its files. */
  clustering?: CompactionClustering;
}

export interface CompactionPlanOptions extends CompactionLayoutOptions {
  branch?: string | undefined;
  paths?: readonly string[];
  selection?: CompactionSelection;
  encryption?: EncryptionOptions;
  signal?: AbortSignal | undefined;
}

export interface PartialCompactionOptions {
  /** Upper bound on separately committed batches. Defaults to ten. */
  maxCommits?: number;
}

export interface CompactOptions
  extends Omit<AppendOptions, 'stageOnly' | 'wapId'>, CompactionLayoutOptions {
  /** Rebase retries reuse outputs and follow the table policy by default. */
  retries?: number;
  paths?: readonly string[];
  selection?: CompactionSelection;
  expectedSnapshotId?: LongLike | null;
  orc?: OrcKeyOptions;
  /**
   * Publish batches separately. A later failure leaves successful batches
   * committed.
   */
  partialProgress?: PartialCompactionOptions;
}

export type CompactionGroupOptions = Omit<
  CompactOptions,
  | 'paths'
  | 'selection'
  | 'partialProgress'
  | 'retries'
  | 'targetFileSizeBytes'
>;

export interface CompactionPlan {
  planId: string;
  tableUuid?: string;
  tableLocation: string;
  metadataLocation?: string;
  metadataUpdatedMs: bigint;
  branch: string;
  snapshotId: bigint | null;
  clustering?: CompactionClustering;
  outputSpecId: number;
  targetFileSizeBytes: bigint;
  deleteFilesToRemove: DeleteFileReference[];
  groups: {
    id: number;
    paths: string[];
    inputBytes: bigint;
  }[];
  inputFiles: number;
  inputBytes: bigint;
  skippedFiles: number;
  removedDeleteFiles: number;
}

export interface CompactionGroupResult {
  planId: string;
  groupId: number;
  snapshotId: bigint | null;
  outputSpecId: number;
  inputPaths: string[];
  inputBytes: bigint;
  addedFiles: DataFileDescriptor[];
  createdFiles: string[];
  outputBytes: bigint;
}

export function compactionSnapshot(
  table: DeepReadonly<TableMetadata>,
  branch: string,
): bigint | null {
  if (
    branch !== mainBranch &&
    storedSnapshotRef(table, branch)?.type !== 'branch'
  ) {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${branch}`);
  }
  return selectSnapshot(table, { ref: branch })?.['snapshot-id'] ?? null;
}

export function compactionSpec(
  table: TableMetadata,
  id: number | undefined,
): PartitionSpec {
  if (id === undefined) {
    return defaultPartitionSpec(table);
  }
  const spec = specsFor(table).find((candidate) => candidate['spec-id'] === id);
  if (!spec) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown compaction output partition spec ${id}`,
    );
  }
  if (!hasPartitionSources(schemaFor(table), spec)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Compaction output partition spec ${id} has retired source columns`,
    );
  }
  return spec;
}

function compactionTargetSize(
  table: TableMetadata,
  override: LongLike | undefined,
): bigint {
  const target = override === undefined
    ? targetFileSize(table.properties)
    : asLong(override, 'targetFileSizeBytes');
  if (target <= 0n) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'targetFileSizeBytes must be a positive integer',
    );
  }
  return target;
}

function assertCompactionSnapshot(
  snapshotId: bigint | null,
  expected: LongLike | null | undefined,
): void {
  if (
    expected !== undefined &&
    (expected === null ? null : asLong(expected, 'expectedSnapshotId')) !==
      snapshotId
  ) {
    throw new CommitConflictError('Compaction snapshot changed');
  }
}

function groupSelector(
  table: TableMetadata,
  selection: CompactionSelection,
  outputSpec: PartitionSpec,
  targetSize: bigint,
) {
  const deleteThreshold = selection.deleteFileThreshold ?? 2 ** 31 - 1;
  if (!Number.isSafeInteger(deleteThreshold) || deleteThreshold < 0) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'deleteFileThreshold must be a non-negative integer',
    );
  }
  const deleteRatio = selection.deleteRatioThreshold ?? 0.3;
  if (!(deleteRatio > 0 && deleteRatio <= 1)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'deleteRatioThreshold must be greater than zero and at most one',
    );
  }
  const pruning =
    selection.where && dataPruning(table, schemaFor(table), selection.where);
  const specs = partitionSpecsById(table);
  const historicalPartition = partitionKey(
    Object.fromEntries(outputSpec.fields.map((field) => [field.name, null])),
  );
  function needsDeleteRewrite(task: FileScanTask): boolean {
    if (task.deletes.length >= deleteThreshold) {
      return true;
    }
    const { recordCount, path } = task.file;
    if (!recordCount) {
      return false;
    }
    let deleted = 0n;
    for (const { file } of task.deletes) {
      if (referencedPositionDeletePath(file) === path) {
        deleted += file.recordCount;
      }
    }
    return (
      Number(deleted < recordCount ? deleted : recordCount) /
        Number(recordCount) >=
      deleteRatio
    );
  }

  const plan = fileRewritePlanner<FileScanTask>(
    targetSize,
    selection,
    ({ file, specId }) =>
      specId === outputSpec['spec-id']
        ? partitionKey(file.partition)
        : historicalPartition,
    needsDeleteRewrite,
  );
  return (tasks: readonly FileScanTask[]) =>
    plan(
      pruning
        ? tasks.filter(({ file, specId }) => {
            const spec = specs.get(specId);
            if (!spec) {
              throw new IcebergError(
                'INVALID_ARGUMENT',
                `Unknown partition spec ${specId}`,
              );
            }
            return pruning.file(file, spec);
          })
        : tasks,
    );
}

export type CompactionBatch = readonly (readonly string[])[];

export async function selectCompaction(
  io: FileIO,
  table: TableMetadata,
  options: CompactionPlanOptions,
  snapshotId: bigint | null,
  batch?: CompactionBatch,
) {
  const outputSpec = compactionSpec(table, options.outputSpecId);
  const order =
    options.clustering &&
    compactionOrder(schemaFor(table), outputSpec, options.clustering);
  const { selection = options.paths === undefined ? {} : undefined, signal } =
    options;
  signal?.throwIfAborted();
  const targetSize = compactionTargetSize(
    table,
    options.targetFileSizeBytes,
  );
  const group = !batch && selection &&
    groupSelector(table, selection, outputSpec, targetSize);
  const paths = options.paths && new Set(options.paths);
  const all =
    snapshotId === null
      ? []
      : await planFiles(withReadSignal(io, signal), table, {
          ref: options.branch ?? mainBranch,
          encryption: options.encryption,
        });
  signal?.throwIfAborted();
  const selected = paths
    ? all.filter((task) => paths.delete(task.file.path))
    : all;
  if (paths?.size) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `No live data file ${paths.values().next().value}`,
    );
  }
  const groupFor = (tasks: FileScanTask[]) => ({
    tasks,
    bytes: tasks.reduce((sum, { file }) => sum + file.fileSize, 0n),
  });
  let groups: FileRewriteGroup<FileScanTask>[];
  if (batch) {
    const byPath = new Map(selected.map((task) => [task.file.path, task]));
    groups = batch.map((paths) =>
      groupFor(
        paths.map((path) => {
          const task = byPath.get(path);
          if (!task) {
            throw new CommitConflictError(
              `Compaction input file has changed: ${path}`,
            );
          }
          return task;
        }),
      ),
    );
  } else if (group) {
    groups = group(selected);
  } else if (selected.length) {
    groups = [groupFor(selected)];
  } else {
    groups = [];
  }
  const tasks = groups.flatMap((group) => group.tasks);
  const removed = tasks.map((task) => task.file);
  const deleteFiles = unusedDeletesAfterRemovingFiles(
    all,
    new Set(removed.map((file) => file.path)),
  );
  return {
    groups,
    removed,
    deleteFiles,
    skippedFiles: all.length - tasks.length,
    outputSpec,
    order,
    targetSize,
  };
}

export async function planCompaction(
  io: FileIO,
  table: TableMetadata,
  options: CompactionPlanOptions = {},
  metadataLocation?: string,
): Promise<CompactionPlan> {
  const snapshotId = compactionSnapshot(table, options.branch ?? mainBranch);
  const {
    groups,
    removed,
    deleteFiles,
    skippedFiles,
    outputSpec,
    targetSize,
  } =
    await selectCompaction(io, table, options, snapshotId);
  const planId = randomUuid();
  const deleteFilesToRemove = deleteFiles.map((file): DeleteFileReference =>
    file.contentOffset === undefined || file.contentOffset === null
      ? file.path
      : { path: file.path, contentOffset: file.contentOffset },
  );
  return {
    planId,
    ...(table['table-uuid'] !== undefined && {
      tableUuid: table['table-uuid'],
    }),
    tableLocation: table.location,
    ...(metadataLocation !== undefined && { metadataLocation }),
    metadataUpdatedMs: asLong(table['last-updated-ms'], 'last-updated-ms'),
    branch: options.branch ?? mainBranch,
    snapshotId,
    ...(options.clustering && {
      clustering: {
        strategy: options.clustering.strategy,
        columns: options.clustering.columns.map((column) =>
          typeof column === 'string' ? column : [...column]
        ),
      },
    }),
    outputSpecId: outputSpec['spec-id'],
    targetFileSizeBytes: targetSize,
    deleteFilesToRemove,
    groups: groups.map(({ tasks, bytes }, id) => ({
      id,
      paths: tasks.map((task) => task.file.path),
      inputBytes: bytes,
    })),
    inputFiles: removed.length,
    inputBytes: groups.reduce((sum, group) => sum + group.bytes, 0n),
    skippedFiles,
    removedDeleteFiles: deleteFiles.length,
  };
}

export async function prepareCompaction(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  options: CompactOptions,
  pipelineLocalCommit = false,
  batch?: CompactionBatch,
): Promise<PreparedChange | undefined> {
  assertWritableMetadata(table, options.encryption);
  const branch = options.branch ?? mainBranch;
  const snapshotId = compactionSnapshot(table, branch);
  assertCompactionSnapshot(snapshotId, options.expectedSnapshotId);
  if (options.paths?.length === 0) {
    return;
  }
  const { groups, removed, deleteFiles, outputSpec, order } =
    await selectCompaction(io, table, options, snapshotId, batch);
  if (!groups.length) {
    return;
  }
  const written = await writeCompactionGroups(
    io, table, tableLocation, options, outputSpec, order, groups,
    pipelineLocalCommit,
  );
  removed.push(...deleteFiles);
  return {
    groups: written.files.length
      ? [{
        content: ManifestContent.Data,
        spec: outputSpec,
        files: written.files,
      }]
      : [],
    created: written.created,
    removed,
    packRewrittenManifests: true,
    ...(written.waitForFinalWrite && {
      waitForFinalWrite: written.waitForFinalWrite,
    }),
    summary: fileChangeSummary(written.files, removed, 'replace'),
  };
}

export { PartialCompactionError } from '../../commit/errors.js';

export async function commitPartialCompaction<Table extends CompactionState>(
  options: CompactOptions,
  plan: () => Promise<CompactionPlan>,
  commit: (
    settings: CompactOptions,
    batch: CompactionBatch,
    table: Table | undefined,
  ) => Promise<Table>,
): Promise<Table | undefined> {
  const { partialProgress, ...settings } = options;
  if (!partialProgress || typeof partialProgress !== 'object') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid partial compaction options',
    );
  }
  const maxCommits = partialProgress.maxCommits ?? 10;
  if (!Number.isSafeInteger(maxCommits) || maxCommits < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Partial compaction maxCommits must be a positive integer',
    );
  }
  const { groups, snapshotId, outputSpecId } = await plan();
  assertCompactionSnapshot(snapshotId, options.expectedSnapshotId);
  const batchSize = Math.ceil(groups.length / maxCommits);
  let expected = snapshotId;
  let table: Table | undefined;
  let committed = 0;
  for (let from = 0; from < groups.length; from += batchSize) {
    const batch = groups
      .slice(from, from + batchSize)
      .map((group) => group.paths);
    try {
      table = await commit(
        {
          ...settings,
          paths: batch.flat(),
          expectedSnapshotId: expected,
          ...(outputSpecId !== undefined && { outputSpecId }),
        },
        batch,
        table,
      );
    } catch (error) {
      if (table) {
        throw new PartialCompactionError(table, expected, committed, error);
      }
      throw error;
    }
    committed++;
    expected = compactionSnapshot(table.metadata, options.branch ?? mainBranch);
  }
  return table;
}
