import { PositionSet } from '../../deletes/position-set.js';
import { mainBranch } from '../../metadata/schema/values.js';
import {
  recordPosition, type PositionsByFile,
} from '../../deletes/positions.js';
import { IcebergError } from '../../errors.js';
import {
  positionDeleteSummary,
  prepareDeletionVectors,
  preparePositionDeletes,
} from '../../write/delete/index.js';
import type { DeleteOptions } from '../../write/delete/index.js';
import {
  addPositionPayload,
  readPositionDeleteRecords,
} from '../../write/delete/payload.js';
import type { PositionPayloadRows } from '../../write/delete/payload.js';
import type { EncryptionOptions, EncryptionWriter }
  from '../../encryption/index.js';
import { withReadSignal } from '../../io/files/file-io.js';
import { CommitConflictError } from '../../commit/errors.js';
import {
  partition,
  readRewriteInputs,
} from '../../deletes/position-rewrite-inputs.js';
import type { LiveData } from '../../deletes/position-rewrite-inputs.js';
import type {
  ContentFileDescriptor,
  HistoricalPartitionLayout,
} from '../../manifests/index.js';
import {
  asLong,
  selectSnapshot,
  stringifyIcebergJson,
} from '../../metadata/index.js';
import type { Field, LongLike, Schema, TableMetadata }
  from '../../metadata/index.js';
import type { OrcKeyOptions } from '../../orc/read/encryption.js';
import { fileRewritePlanner } from '../files/rewrite-groups.js';
import type {
  PlannedFileRewriteGroup,
  FileRewriteSelection,
} from '../files/rewrite-groups.js';
import { targetFileSize } from '../../write/rolling-writer.js';
import type { FileIO, WritableFileIO } from '../../io/files/file-io.js';
import {
  readPositionDeleteEntries,
} from '../../scan/delete-files/positions.js';
import type { FileScanTask, PlannedFile } from '../../scan/planning/index.js';
import { snapshotRef } from '../../table/snapshot-refs.js';
import {
  assertWritableMetadata,
  cleanupFiles,
  deleteFileFormat,
} from '../../write/index.js';
import type { ContentGroup, PreparedChange } from '../../write/index.js';

export interface RewritePositionDeleteFilesOptions extends DeleteOptions {
  /** Retry by planning against the refreshed table. Defaults to zero. */
  retries?: number;
  paths?: readonly string[];
  selection?: FileRewriteSelection;
  expectedSnapshotId?: LongLike | null;
  orc?: OrcKeyOptions;
}

function indexVectors(data: LiveData, vectors: readonly PlannedFile[]) {
  const vectorByPath = new Map<
    string, { file: ContentFileDescriptor; applies: boolean }
  >();
  for (const vector of vectors) {
    const path = vector.file.referencedDataFile;
    if (!path) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing referenced data file for deletion vector ${vector.file.path}`,
      );
    }
    if (vectorByPath.has(path)) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Multiple deletion vectors for ${path}`,
      );
    }
    const target = data.get(path);
    const applies =
      target?.partition === partition(vector) &&
      target.task.dataSequenceNumber <= vector.dataSequenceNumber;
    vectorByPath.set(path, { file: vector.file, applies });
  }
  return vectorByPath;
}

async function readGroupPayloads(
  read: FileIO,
  table: TableMetadata,
  tasks: readonly PlannedFile[],
  key: string,
  {
    data, payloadSchemas, encryption, options, signal, removed,
  }: {
    data: LiveData;
    payloadSchemas: ReadonlyMap<string, Schema>;
    encryption: EncryptionOptions | undefined;
    options: RewritePositionDeleteFilesOptions;
    signal: AbortSignal | undefined;
    removed: ContentFileDescriptor[];
  },
) {
  const layoutsByPayload = new Map<
    string,
    {
      fields: Field[] | undefined;
      positions: PositionsByFile;
      rows: PositionPayloadRows;
      sequence: bigint;
    }
  >();
  for (const { file, dataSequenceNumber } of tasks) {
    signal?.throwIfAborted();
    const { fields, records } = await readPositionDeleteRecords(
      read,
      file,
      table,
      encryption,
      options.orc,
      payloadSchemas.get(file.path),
    );
    const shape = fields ? stringifyIcebergJson(fields) : '';
    let layout = layoutsByPayload.get(shape);
    if (!layout) {
      const positions: PositionsByFile = new Map();
      const rows: PositionPayloadRows = new Map();
      layout = { fields, positions, rows, sequence: 0n };
      layoutsByPayload.set(shape, layout);
    }
    if (dataSequenceNumber > layout.sequence) {
      layout.sequence = dataSequenceNumber;
    }
    for (const { path, position, payload } of records) {
      const target = data.get(path);
      if (
        !target ||
        target.partition !== key ||
        target.task.dataSequenceNumber > dataSequenceNumber ||
        (file.referencedDataFile != null &&
          path !== file.referencedDataFile)
      ) {
        continue;
      }
      if (position >= target.task.file.recordCount) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Invalid position ${position} in ${path}`,
        );
      }
      recordPosition(layout.positions, target.task, position);
      if (payload) {
        addPositionPayload(layout.rows, path, position, payload);
      }
    }
    removed.push(file);
  }
  return layoutsByPayload;
}

async function rewriteLegacyPositionDeletes(
  io: WritableFileIO,
  read: FileIO,
  table: TableMetadata,
  root: string,
  planned: readonly PlannedFileRewriteGroup<PlannedFile>[],
  inputs: Awaited<ReturnType<typeof readRewriteInputs>>,
  options: RewritePositionDeleteFilesOptions,
  encryption: EncryptionOptions | undefined,
  signal: AbortSignal | undefined,
): Promise<PreparedChange> {
  const { data, layouts, payloadSchemas } = inputs;
  const groups: ContentGroup[] = [];
  const created: string[] = [];
  const removed: ContentFileDescriptor[] = [];
  const format = deleteFileFormat(table) === 'orc' ? 'orc' : 'parquet';
  try {
    for (const { tasks } of planned) {
      const first = tasks[0];
      const layoutsByPayload = await readGroupPayloads(
        read,
        table,
        tasks,
        partition(first),
        { data, payloadSchemas, encryption, options, signal, removed },
      );
      for (const {
        fields,
        positions,
        rows,
        sequence,
      } of layoutsByPayload.values()) {
        if (!positions.size) {
          continue;
        }
        const result = await preparePositionDeletes(
          io,
          table,
          root,
          positions,
          { ...options, format },
          {
            historicalLayouts: layouts,
            ...(fields && { payload: { fields, rows } }),
          },
        );
        for (const path of result.created) {
          created.push(path);
        }
        for (const group of result.groups) {
          groups.push({ ...group, dataSequenceNumber: sequence });
        }
      }
    }
  } catch (error) {
    await cleanupFiles(io, created);
    throw error;
  }
  return {
    groups,
    created,
    removed,
    summary: {
      operation: 'replace',
      ...positionDeleteSummary(
        groups.flatMap((group) => group.files),
        removed,
      ),
    },
  };
}

async function migratePositionDeletes(
  io: WritableFileIO,
  table: TableMetadata,
  root: string,
  data: LiveData,
  {
    vectors, legacy, selected, historicalLayouts, encryption, options,
  }: {
    vectors: readonly PlannedFile[];
    legacy: readonly PlannedFile[];
    selected: readonly PlannedFile[];
    historicalLayouts: ReadonlyMap<string, HistoricalPartitionLayout>;
    encryption: EncryptionWriter | undefined;
    options: RewritePositionDeleteFilesOptions;
  },
): Promise<PreparedChange> {
  const read = withReadSignal(io, options.signal);
  const vectorByPath = indexVectors(data, vectors);
  const positions = new Map<
    string,
    { task: FileScanTask; values: PositionSet; dataSequenceNumber: bigint }
  >();
  const targetPartitions = new Map<string, bigint>();
  const merge = async (
    input: PlannedFile,
    selectTargets: boolean,
  ): Promise<void> => {
    const key = partition(input);
    const sequence = input.dataSequenceNumber;
    const reference = input.file.referencedDataFile;
    const minSequence = targetPartitions.get(key);
    if (
      !selectTargets &&
      (minSequence === undefined ||
        sequence < minSequence ||
        (reference != null && !positions.has(reference)))
    ) {
      return;
    }
    options.signal?.throwIfAborted();
    for await (const [path, ordinal] of readPositionDeleteEntries(
      read,
      input.file,
      options.encryption,
      options.orc,
      { signal: options.signal },
    )) {
      const target = data.get(path);
      if (
        !target ||
        target.partition !== key ||
        target.task.dataSequenceNumber > sequence ||
        vectorByPath.get(path)?.applies ||
        (reference != null && path !== reference)
      ) {
        continue;
      }
      let record = positions.get(path);
      if (!record) {
        if (!selectTargets) {
          continue;
        }
        const dataSequence = target.task.dataSequenceNumber;
        const previous = targetPartitions.get(key);
        if (previous === undefined || dataSequence < previous) {
          targetPartitions.set(key, dataSequence);
        }
        record = {
          task: target.task,
          values: new PositionSet(),
          dataSequenceNumber: sequence,
        };
        positions.set(path, record);
      }
      if (sequence > record.dataSequenceNumber) {
        record.dataSequenceNumber = sequence;
      }
      if (ordinal >= target.task.file.recordCount) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Invalid position ${ordinal} in ${path}`,
        );
      }
      record.values.add(ordinal);
    }
  };
  for (const input of selected) {
    await merge(input, true);
  }
  // Creating a vector supersedes all legacy deletes for its data file,
  // including unselected inputs.
  const selectedPaths = new Set(selected.map(({ file }) => file.path));
  for (const input of legacy) {
    if (!selectedPaths.has(input.file.path)) {
      await merge(input, false);
    }
  }
  options.signal?.throwIfAborted();
  const removed = selected.map(({ file }) => file);
  for (const path of positions.keys()) {
    const stale = vectorByPath.get(path);
    if (stale) {
      removed.push(stale.file);
    }
  }
  return prepareDeletionVectors(io, table, root, positions, removed, {
    operation: 'replace',
    encryption,
    signal: options.signal,
    historicalLayouts,
    transformResolver: options.transformResolver,
  });
}

export async function preparePositionDeleteRewrite(
  io: WritableFileIO,
  table: TableMetadata,
  root: string,
  options: RewritePositionDeleteFilesOptions,
): Promise<PreparedChange | undefined> {
  const { encryption, expectedSnapshotId, paths, signal } = options;
  signal?.throwIfAborted();
  const version = table['format-version'];
  if (version < 2) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Rewriting position delete files requires Iceberg v2 or later',
    );
  }
  const writer = assertWritableMetadata(table, encryption);
  const branch = options.branch ?? mainBranch;
  if (branch !== mainBranch && snapshotRef(table, branch)?.type !== 'branch') {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${branch}`);
  }
  const snapshot = selectSnapshot(table, { ref: branch });
  const expected =
    expectedSnapshotId == null
      ? expectedSnapshotId
      : asLong(expectedSnapshotId, 'expectedSnapshotId');
  if (
    expected !== undefined &&
    expected !== (snapshot?.['snapshot-id'] ?? null)
  ) {
    throw new CommitConflictError('Position delete rewrite snapshot changed');
  }
  if (paths?.length === 0) {
    return;
  }

  const selected = paths && new Set(paths);
  const selection =
    version >= 3
      ? { rewriteAll: true, ...options.selection }
      : (options.selection ?? (selected ? { rewriteAll: true } : {}));
  const plan = fileRewritePlanner(
    targetFileSize(table.properties, true),
    selection,
    partition,
  );
  const read = withReadSignal(io, signal);
  const inputs = await readRewriteInputs(
    read,
    table,
    snapshot,
    encryption,
    selected,
  );
  const { data, deletes, legacy, vectors, layouts } = inputs;
  const planned = plan(deletes);
  if (!planned.length) {
    return;
  }
  if (version >= 3) {
    return migratePositionDeletes(
      io,
      table,
      root,
      data,
      {
        vectors,
        legacy,
        selected: planned.flatMap((group) => group.tasks),
        historicalLayouts: layouts,
        encryption: writer,
        options,
      },
    );
  }
  return rewriteLegacyPositionDeletes(
    io,
    read,
    table,
    root,
    planned,
    inputs,
    options,
    encryption,
    signal,
  );
}
