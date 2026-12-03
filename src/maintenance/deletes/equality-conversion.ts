import { requiredValue } from '../../required-value.js';
import { CommitConflictError } from '../../commit/errors.js';
import {
  recordPosition, type PositionsByFile,
} from '../../deletes/positions.js';
import { IcebergError } from '../../errors.js';
import { withReadSignal, type WritableFileIO } from '../../io/files/file-io.js';
import type { ReadLimits } from '../../io/read/limits.js';
import { EntryStatus, FileContent } from '../../manifests/index.js';
import type { ContentFileDescriptor, LoadedManifest }
  from '../../manifests/index.js';
import {
  asLong, partitionSpecsById, selectSnapshot, storedSnapshotRef,
} from '../../metadata/index.js';
import type {
  LongLike, Snapshot, TableMetadata,
} from '../../metadata/index.js';
import { mainBranch } from '../../metadata/schema/values.js';
import type { OrcKeyOptions } from '../../orc/read/encryption.js';
import { scanPlannedRowsWithPosition } from '../../scan/index.js';
import {
  planFilesWithManifests, scanSchema,
} from '../../scan/planning/index.js';
import type { FileScanTask } from '../../scan/planning/index.js';
import { prepareDeletionVectors } from '../../write/delete/index.js';
import type { DeleteOptions } from '../../write/delete/index.js';
import { positionDeleteLayouts } from '../../write/delete/partition.js';
import { migratePositionDeletes } from '../../write/delete/vectors.js';
import { assertWritableMetadata } from '../../write/index.js';
import type { PreparedChange } from '../../write/index.js';

export interface ConvertEqualityDeletesOptions extends DeleteOptions {
  /** Convert these live equality delete files. Defaults to every live file. */
  paths?: readonly string[];
  expectedSnapshotId?: LongLike | null;
  orc?: OrcKeyOptions;
  readLimits?: ReadLimits;
}

export async function prepareEqualityDeleteConversion(
  io: WritableFileIO,
  table: TableMetadata,
  root: string,
  options: ConvertEqualityDeletesOptions,
): Promise<PreparedChange | undefined> {
  const { encryption, expectedSnapshotId, paths, signal } = options;
  signal?.throwIfAborted();
  if (table['format-version'] < 3) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Converting equality deletes requires Iceberg v3 or later',
    );
  }
  const writer = assertWritableMetadata(table, encryption);
  const ref = options.branch ?? mainBranch;
  if (ref !== mainBranch && storedSnapshotRef(table, ref)?.type !== 'branch') {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${ref}`);
  }
  const snapshot = selectSnapshot(table, { ref });
  if (
    expectedSnapshotId !== undefined &&
    (expectedSnapshotId === null
      ? null
      : asLong(expectedSnapshotId, 'expectedSnapshotId')) !==
      (snapshot?.['snapshot-id'] ?? null)
  ) {
    throw new CommitConflictError(
      'Equality delete conversion snapshot changed',
    );
  }
  if (paths?.length === 0) {
    return;
  }
  if (!snapshot) {
    selectEqualityDeletes([], paths);
    return;
  }

  const read = withReadSignal(io, signal);
  const { tasks, prior, loaded } = await planFilesWithManifests(
    read, table, { ref, encryption, readLimits: options.readLimits },
  );
  const selected = selectEqualityDeletes(loaded.values(), paths);
  if (!selected.size) {
    return;
  }
  const positions = await equalityDeletePositions(
    io, table, snapshot, tasks, selected, options,
  );
  const historicalLayouts = table['format-version'] === 3
    ? await positionDeleteLayouts(
        read, table, partitionSpecsById(table), positions, options,
      )
    : undefined;
  const previous = await migratePositionDeletes(io, table, positions, options);
  const converted = await prepareDeletionVectors(
    io, table, root, positions, [...selected.values(), ...previous], {
      operation: 'replace',
      encryption: writer,
      signal,
      historicalLayouts,
      transformResolver: options.transformResolver,
    },
  );
  return { ...converted, prior, loaded };
}

function selectEqualityDeletes(
  manifests: Iterable<LoadedManifest, unknown, unknown>,
  paths: readonly string[] | undefined,
): Map<string, ContentFileDescriptor> {
  const requested = paths && new Set(paths);
  const selected = new Map<string, ContentFileDescriptor>();
  for (const { entries } of manifests) {
    for (const { status, file } of entries) {
      if (
        status !== EntryStatus.Deleted &&
        file.content === FileContent.EqualityDeletes &&
        (!requested || requested.delete(file.path))
      ) {
        selected.set(file.path, file);
      }
    }
  }
  const unknown = requested?.values().next().value;
  if (unknown !== undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT', `No live equality delete file ${unknown}`,
    );
  }
  return selected;
}

async function equalityDeletePositions(
  io: WritableFileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  tasks: readonly FileScanTask[],
  selected: ReadonlyMap<string, ContentFileDescriptor>,
  options: ConvertEqualityDeletesOptions,
): Promise<PositionsByFile> {
  const { branch, encryption, orc, signal, readLimits } = options;
  // Let the normal scan resolve historical equality keys and row positions.
  // Only selected equality files contribute the _deleted marker.
  const affected = new Map<string, FileScanTask>();
  const equalityTasks = tasks.flatMap((task) => {
    const deletes = task.deletes.filter(({ file }) => selected.has(file.path));
    if (!deletes.length) {
      return [];
    }
    affected.set(task.file.path, task);
    return [{ ...task, deletes }];
  });
  const positions: PositionsByFile = new Map();
  const scanned = new Map<string, bigint>();
  const scan = scanPlannedRowsWithPosition(
    io,
    table,
    scanSchema(table, snapshot, { ref: branch ?? mainBranch }),
    {
      columns: ['_deleted'],
      encryption,
      readLimits,
      ...(signal && { signal }),
      ...(orc && { orc: { ...orc, missingKey: 'error' } }),
    },
    equalityTasks,
    undefined,
    [snapshot],
  );
  for await (const { row, task, position } of scan) {
    const path = task.file.path;
    scanned.set(path, position + 1n);
    if (row._deleted === true) {
      const original = requiredValue(
        affected.get(path),
        "equalityDeletePositions lookup result",
      );
      recordPosition(positions, original, position);
    }
  }
  for (const [path, { file }] of affected) {
    if ((scanned.get(path) ?? 0n) !== file.recordCount) {
      throw new IcebergError(
        'CORRUPT_DATA', `Row count changed while converting deletes in ${path}`,
      );
    }
  }
  return positions;
}
