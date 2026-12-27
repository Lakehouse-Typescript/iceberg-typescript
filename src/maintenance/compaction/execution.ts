import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import { compactionOrder } from './order.js';
import { CommitConflictError } from '../../commit/errors.js';
import { assertWriteRequirements } from '../../write/guards.js';
import type {
  CompactionGroupOptions,
  CompactionGroupResult,
  CompactionPlan,
  CompactionPlanOptions,
} from './index.js';
import {
  compactionSnapshot,
  compactionSpec,
  selectCompaction,
} from './index.js';
import {
  asLong,
  schemaFor,
} from '../../metadata/index.js';
import type { TableMetadata } from '../../metadata/index.js';
import { isDataFormat } from '../../io/files/formats.js';
import { FileContent } from '../../manifests/wire.js';
import type { DataFileDescriptor } from '../../write/append/index.js';
import {
  cleanupFiles,
  isWritableFileIO,
  type FileIO,
} from '../../io/files/file-io.js';
import { writeCompactionGroups } from './writer.js';
import {
  assertCompactionGroupResultValid,
  assertCompactionPlanValid,
} from './protocol.js';

export async function executeCompactionGroup(
  io: FileIO,
  table: TableMetadata,
  metadataLocation: string | undefined,
  plan: CompactionPlan,
  groupId: number,
  options: CompactionGroupOptions = {},
): Promise<CompactionGroupResult> {
  if (!isWritableFileIO(io)) {
    throw new IcebergError(
      'INVALID_OPERATION', 'Compaction workers require writable file I/O',
    );
  }
  assertCompactionPlanValid(plan);
  const group = plan.groups.find(({ id }) => id === groupId);
  if (!group) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Compaction plan does not include group ${groupId}`,
    );
  }
  assertWorkerOptions(options, plan);
  assertPlanTable(table, metadataLocation, plan);
  assertWriteRequirements(table, plan.branch, options, 'Compaction');
  const planned = await selectCompaction(
    io,
    table,
    {
      branch: plan.branch,
      paths: group.paths,
      outputSpecId: plan.outputSpecId,
      ...(options.encryption && { encryption: options.encryption }),
      ...(options.signal && { signal: options.signal }),
    } satisfies CompactionPlanOptions,
    plan.snapshotId,
  );
  const plannedGroup = planned.groups[0];
  if (!matchesPlannedGroup(planned, plannedGroup, group, plan.outputSpecId)) {
    throw new CommitConflictError(
      `Compaction inputs changed for group ${groupId}`,
    );
  }
  const tasks = requiredValue(plannedGroup, 'compaction group').tasks;
  const outputSpec = compactionSpec(table, plan.outputSpecId);
  const order = plan.clustering &&
    compactionOrder(schemaFor(table), outputSpec, plan.clustering);
  const written = await writeCompactionGroups(
    io,
    table,
    table.location,
    {
      ...options,
      branch: plan.branch,
      outputSpecId: plan.outputSpecId,
      targetFileSizeBytes: plan.targetFileSizeBytes,
    },
    outputSpec,
    order,
    [{ tasks, bytes: group.inputBytes }],
  );
  try {
    await written.waitForFinalWrite?.();
    const addedFiles: DataFileDescriptor[] = written.files.map((file) => {
      if (file.content !== FileContent.Data || !isDataFormat(file.format)) {
        throw new IcebergError(
          'INVALID_METADATA', 'Compaction writer returned a non-data file',
        );
      }
      return {
        ...file,
        content: FileContent.Data,
        format: file.format,
        specId: plan.outputSpecId,
      };
    });
    const result: CompactionGroupResult = {
      planId: plan.planId,
      groupId,
      snapshotId: plan.snapshotId,
      outputSpecId: plan.outputSpecId,
      inputPaths: [...group.paths],
      inputBytes: group.inputBytes,
      addedFiles,
      createdFiles: written.created,
      outputBytes: addedFiles.reduce(
        (sum, file) =>
          sum + asLong(file.fileSize, 'compaction output file size'),
        0n,
      ),
    };
    assertCompactionGroupResultValid(result);
    return result;
  } catch (error) {
    await cleanupFiles(io, written.created);
    throw error;
  }
}

function assertWorkerOptions(
  options: CompactionGroupOptions,
  plan: CompactionPlan,
): void {
  let expectedSnapshotId: bigint | null | undefined;
  if (options.expectedSnapshotId === null) {
    expectedSnapshotId = null;
  } else if (options.expectedSnapshotId !== undefined) {
    expectedSnapshotId = asLong(
      options.expectedSnapshotId,
      'expectedSnapshotId',
    );
  }
  if (
    (options.branch !== undefined && options.branch !== plan.branch) ||
    (options.outputSpecId !== undefined &&
      options.outputSpecId !== plan.outputSpecId) ||
    (expectedSnapshotId !== undefined &&
      expectedSnapshotId !== plan.snapshotId) ||
    (options.clustering !== undefined &&
      !sameClustering(options.clustering, plan.clustering))
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Compaction worker options differ from the plan',
    );
  }
}

function sameClustering(
  left: NonNullable<CompactionGroupOptions['clustering']>,
  right: CompactionPlan['clustering'],
): boolean {
  if (
    !right || left.strategy !== right.strategy ||
    left.columns.length !== right.columns.length
  ) {
    return false;
  }
  return left.columns.every((column, index) => {
    const planned = right.columns[index];
    if (typeof column === 'string') {
      return column === planned;
    }
    if (typeof planned === 'string' || planned === undefined) {
      return false;
    }
    return column.length === planned.length &&
      column.every((part, partIndex) => part === planned[partIndex]);
  });
}

function assertPlanTable(
  table: TableMetadata,
  metadataLocation: string | undefined,
  plan: CompactionPlan,
): void {
  if (
    table.location !== plan.tableLocation ||
    (plan.metadataLocation !== undefined &&
      metadataLocation !== plan.metadataLocation) ||
    table['table-uuid'] !== plan.tableUuid ||
    asLong(table['last-updated-ms'], 'last-updated-ms') !==
      plan.metadataUpdatedMs || compactionSnapshot(table, plan.branch) !==
      plan.snapshotId
  ) {
    throw new CommitConflictError('Compaction table changed after planning');
  }
}

function matchesPlannedGroup(
  planned: Awaited<ReturnType<typeof selectCompaction>>,
  plannedGroup: Awaited<ReturnType<typeof selectCompaction>>['groups'][number]
    | undefined,
  group: CompactionPlan['groups'][number],
  outputSpecId: number,
): boolean {
  return planned.outputSpec['spec-id'] === outputSpecId &&
    planned.groups.length === 1 &&
    plannedGroup?.bytes === group.inputBytes &&
    plannedGroup.tasks.length === group.paths.length &&
    !plannedGroup.tasks.some((task, index) =>
      task.file.path !== group.paths[index]
    );
}

