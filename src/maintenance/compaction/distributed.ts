import { mainBranch } from '../../metadata/schema/values.js';
import {
  asLong,
  selectSnapshot,
  storedSnapshotRef,
} from '../../metadata/index.js';
import type { DeepReadonly, TableMetadata } from '../../metadata/index.js';
import { FileContent } from '../../manifests/wire.js';
import { CommitConflictError } from '../../commit/errors.js';
import { IcebergError } from '../../errors.js';
import type { DataFileDescriptor } from '../../write/append/index.js';
import type {
  DeleteFileReference,
  FileDelta,
  RewriteFilesOptions,
} from '../../write/file-delta/index.js';
import type {
  CompactionGroupResult,
  CompactionPlan,
} from './index.js';
import {
  assertCompactionGroupResultValid,
  assertCompactionPlanValid,
} from './protocol.js';

export interface CompactionCommitter<Result> {
  readonly metadata: DeepReadonly<TableMetadata>;
  readonly metadataLocation?: string;
  rewriteFiles(
    files: FileDelta,
    options?: RewriteFilesOptions,
  ): Promise<Result>;
}

export function compactionResultsToFileDelta(
  plan: CompactionPlan,
  results: readonly CompactionGroupResult[],
): FileDelta {
  assertCompactionPlanValid(plan);
  if (results.length !== plan.groups.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Every compaction group must return one result',
    );
  }
  const groups = new Map(plan.groups.map((group) => [group.id, group]));
  const seenResults = new Set<number>();
  const inputPaths = plan.groups.flatMap(({ paths }) => paths);
  const inputPathSet = new Set(inputPaths);
  const removedDeletePaths = new Set(
    plan.deleteFilesToRemove.map((file) =>
      typeof file === 'string' ? file : file.path
    ),
  );
  const addedFiles: DataFileDescriptor[] = [];
  const addedPaths = new Set<string>();
  for (const result of results) {
    assertCompactionGroupResultValid(result);
    const group = groups.get(result.groupId);
    if (
      !group || seenResults.has(result.groupId) ||
      result.planId !== plan.planId ||
      result.snapshotId !== plan.snapshotId ||
      result.outputSpecId !== plan.outputSpecId ||
      result.inputBytes !== group.inputBytes ||
      result.inputPaths.length !== group.paths.length ||
      result.inputPaths.some((path, index) => path !== group.paths[index])
    ) {
      throw new CommitConflictError(
        `Compaction result does not match group ${result.groupId}`,
      );
    }
    seenResults.add(result.groupId);
    const files = new Set(result.addedFiles.map(({ path }) => path));
    const createdFiles = new Set(result.createdFiles);
    if (
      files.size !== result.addedFiles.length ||
      createdFiles.size !== result.createdFiles.length ||
      createdFiles.size !== files.size ||
      [...createdFiles].some((path) => !files.has(path))
    ) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Invalid output files for compaction group ${result.groupId}`,
      );
    }
    const outputBytes = result.addedFiles.reduce((sum, file) => {
      const size = asLong(file.fileSize, 'compaction output file size');
      if (size < 0n) {
        throw new IcebergError(
          'INVALID_METADATA', 'Compaction output file size is negative',
        );
      }
      return sum + size;
    }, 0n);
    if (outputBytes !== result.outputBytes) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Compaction result has invalid output size for group ${result.groupId}`,
      );
    }
    for (const file of result.addedFiles) {
      if (
        file.content !== FileContent.Data ||
        file.specId !== plan.outputSpecId ||
        inputPathSet.has(file.path) || removedDeletePaths.has(file.path) ||
        addedPaths.has(file.path)
      ) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Compaction result has an invalid output file ${file.path}`,
        );
      }
      addedPaths.add(file.path);
      addedFiles.push(file);
    }
  }
  return {
    addDataFiles: addedFiles,
    removeDataFiles: inputPaths,
    removeDeleteFiles: uniqueDeleteReferences(plan.deleteFilesToRemove),
  };
}

export async function commitDistributedCompaction<Result>(
  table: CompactionCommitter<Result>,
  plan: CompactionPlan,
  results: readonly CompactionGroupResult[],
  options: RewriteFilesOptions = {},
): Promise<Result | undefined> {
  assertCompactionPlanValid(plan);
  if (plan.groups.length === 0) {
    if (results.length !== 0) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'An empty compaction plan has no group results',
      );
    }
    return;
  }
  const metadata = table.metadata;
  const branch = plan.branch || mainBranch;
  const actualSnapshot = selectSnapshot(metadata, { ref: branch })?.[
    'snapshot-id'
  ] ?? null;
  if (
    (branch !== mainBranch &&
      storedSnapshotRef(metadata, branch)?.type !== 'branch') ||
    metadata['table-uuid'] !== plan.tableUuid ||
    metadata.location !== plan.tableLocation ||
    (plan.metadataLocation !== undefined &&
      table.metadataLocation !== plan.metadataLocation) ||
    asLong(metadata['last-updated-ms'], 'last-updated-ms') !==
      plan.metadataUpdatedMs ||
    actualSnapshot !== plan.snapshotId
  ) {
    throw new CommitConflictError('Compaction table changed after planning');
  }
  if (
    options.branch !== undefined && options.branch !== plan.branch ||
    (options.expectedSnapshotId !== undefined &&
      (options.expectedSnapshotId === null
        ? null
        : asLong(options.expectedSnapshotId, 'expectedSnapshotId')) !==
        plan.snapshotId) ||
    (options.validateFromSnapshot !== undefined &&
      (plan.snapshotId === null ||
        asLong(options.validateFromSnapshot, 'validateFromSnapshot') !==
          plan.snapshotId))
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Compaction commit options differ from the plan',
    );
  }
  const files = compactionResultsToFileDelta(plan, results);
  return table.rewriteFiles(files, {
    ...options,
    branch,
    expectedSnapshotId: plan.snapshotId,
    ...(plan.snapshotId !== null && {
      validateFromSnapshot: plan.snapshotId,
    }),
  });
}

function uniqueDeleteReferences(
  references: readonly DeleteFileReference[],
): DeleteFileReference[] {
  const unique = new Map<string, DeleteFileReference>();
  for (const reference of references) {
    const key = typeof reference === 'string'
      ? JSON.stringify([reference, null])
      : JSON.stringify([
          reference.path,
          asLong(reference.contentOffset, 'contentOffset').toString(),
        ]);
    unique.set(key, reference);
  }
  return [...unique.values()];
}
