import { requiredValue } from '../../required-value.js';
import { mainBranch } from '../../metadata/schema/values.js';
import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import { compactionOrder } from './order.js';
import type { CompactionClustering } from './order.js';
import { withReadSignal } from '../../io/files/file-io.js';
import { CommitConflictError, PartialCompactionError }
  from '../../commit/errors.js';
import type { CompactionState } from '../../commit/errors.js';
import {
  hasPartitionSources,
  referencedPositionDeletePath,
} from '../../manifests/index.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import {
  partitionSpecsById,
  asLong,
  isUnpartitioned,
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
import { iterateScanRows, writeRowsFromScan } from '../../rows/batches.js';
import type { Row } from '../../rows/index.js';
import type { FileIO, WritableFileIO } from '../../io/files/file-io.js';
import type { ScanOptions } from '../../scan/planning/options.js';
import { dataPruning } from '../../scan/planning/manifest-pruning.js';
import { planFiles } from '../../scan/planning/file-plans.js';
import type { FileScanTask } from '../../scan/planning/index.js';
import { scanRowsForWrite } from '../../scan/index.js';
import { partitionKey } from '../../values/index.js';
import {
  assertWritableMetadata,
  cleanupFiles,
  defaultPartitionSpec,
  fileChangeSummary,
  rowPartitioner,
  unusedDeletesAfterRemovingFiles,
  writeDataFiles,
} from '../../write/index.js';
import type { AppendOptions, PreparedChange } from '../../write/index.js';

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
  /** Rebase retries reuse prepared outputs. Defaults to zero. */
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

export interface CompactionPlan {
  snapshotId: bigint | null;
  outputSpecId?: number;
  groups: { paths: string[]; inputBytes: bigint }[];
  inputFiles: number;
  inputBytes: bigint;
  skippedFiles: number;
  removedDeleteFiles: number;
}

function compactionSnapshot(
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

function compactionSpec(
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

async function selectCompaction(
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
  const targetSize = options.targetFileSizeBytes === undefined
    ? targetFileSize(table.properties)
    : asLong(options.targetFileSizeBytes, 'targetFileSizeBytes');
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
  };
}

export async function planCompaction(
  io: FileIO,
  table: TableMetadata,
  options: CompactionPlanOptions = {},
): Promise<CompactionPlan> {
  const snapshotId = compactionSnapshot(table, options.branch ?? mainBranch);
  const { groups, removed, deleteFiles, skippedFiles, outputSpec } =
    await selectCompaction(io, table, options, snapshotId);
  return {
    snapshotId,
    outputSpecId: outputSpec['spec-id'],
    groups: groups.map(({ tasks, bytes }) => ({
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
  const lineage = table['format-version'] >= 3;
  const partition =
    order && !isUnpartitioned(outputSpec)
      ? rowPartitioner(
          schemaFor(table),
          outputSpec,
          undefined,
          lineage ? options.transformResolver : undefined,
        )
      : undefined;
  const read: ScanOptions = {
    ref: branch,
    encryption: options.encryption,
    lineage,
    ...(options.signal && { signal: options.signal }),
    ...(options.orc && { orc: { ...options.orc, missingKey: 'error' } }),
  };
  const files: ContentFileDescriptor[] = [];
  const created: string[] = [];
  let waitForFinalWrite: (() => Promise<void>) | undefined;
  try {
    for (const [index, { tasks }] of groups.entries()) {
      const input = scanRowsForWrite(io, table, read, { tasks });
      const rows = order
        ? await clusteredRows(input, order, partition, options.signal)
        : writeRowsFromScan(input);
      const prepared = await writeDataFiles(
        io,
        table,
        tableLocation,
        rows,
        options,
        {
          preserveLineage: lineage,
          reuseScannedRows: true,
          outputSpec,
          preserveInputOrder: order !== undefined,
          ...(pipelineLocalCommit && {
            overlapLocalWrites:
              index === groups.length - 1 ? 'commit' : 'files',
          }),
        },
      );
      for (const file of prepared.files) {
        files.push(file);
      }
      if (prepared.waitForFinalWrite) {
        const waitForFile = prepared.waitForFinalWrite;
        const file = requiredValue(
          prepared.files[0],
          "prepareCompaction files element",
        );
        // Cleanup may only remove files that this operation successfully wrote.
        let pending: Promise<void> | undefined;
        waitForFinalWrite = () =>
          (pending ??= waitForFile().then(() => {
            created.push(file.path);
          }));
      } else {
        for (const file of prepared.files) {
          created.push(file.path);
        }
      }
    }
  } catch (error) {
    await waitForFinalWrite?.().catch(() => {});
    await cleanupFiles(io, created);
    throw error;
  }
  removed.push(...deleteFiles);
  return {
    groups: files.length
      ? [{ content: ManifestContent.Data, spec: outputSpec, files }]
      : [],
    created,
    removed,
    packRewrittenManifests: true,
    ...(waitForFinalWrite && { waitForFinalWrite }),
    summary: fileChangeSummary(files, removed, 'replace'),
  };
}

async function clusteredRows(
  input: ReturnType<typeof scanRowsForWrite>,
  order: ReturnType<typeof compactionOrder>,
  partition: ReturnType<typeof rowPartitioner> | undefined,
  signal?: AbortSignal,
) {
  const records: {
    row: Row;
    key: Buffer;
    partition: string;
  }[] = [];
  for await (const row of iterateScanRows(input, () => true, signal)) {
    records.push({
      row,
      key: order(row),
      partition: partition ? partitionKey(partition(row)) : '',
    });
  }
  signal?.throwIfAborted();
  records.sort((left, right) => {
    if (left.partition === right.partition) {
      return left.key.compare(right.key);
    }
    if (left.partition < right.partition) {
      return -1;
    }
    return 1;
  });
  return records.map(({ row }) => row);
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
