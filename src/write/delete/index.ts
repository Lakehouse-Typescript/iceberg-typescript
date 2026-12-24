import { mainBranch, asLong } from '../../metadata/schema/values.js';
import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import {
  addPositionPayload,
  assertUnprotectedDeleteFields,
  deletePayloadFields,
  projectDeletePayload,
  type PositionDeletePayload,
  type PositionPayloadRows,
} from './payload.js';
import { positionDeleteLayouts } from './partition.js';
import { preparePositionDeleteFiles } from './position-files.js';
import type {
  DeleteOptions, PositionDelete, PositionDeleteOptions, Positions,
  RowDeleteOptions,
} from './types.js';
import {
  migratePositionDeletes, prepareDeletionVectors,
} from './vectors.js';
import type { FileIO, WritableFileIO } from '../../io/files/file-io.js';
import {
  EntryStatus, FileContent, type ContentFileDescriptor,
  type HistoricalPartitionLayout,
} from '../../manifests/index.js';
import { partitionSpecsById } from '../../metadata/partitioning/layout.js';
import { schemaFor } from '../../metadata/schema/schema.js';
import { fieldPath } from '../../metadata/schema/fields.js';
import type { TableMetadata } from '../../metadata/index.js';
import {
  bindPredicate, bindScanPredicate, type Predicate,
} from '../../predicate/index.js';
import { writeRowsFromScan } from '../../rows/batches.js';
import { copyOnWrite, planRowRewrite } from '../rows/rewrite.js';
import { scanRowsForWrite, scanRowsWithPosition } from '../../scan/index.js';
import type { ScanOptions } from '../../scan/planning/options.js';
import {
  planFiles,
  planFilesWithManifests,
} from '../../scan/planning/file-plans.js';
import { snapshotRef } from '../../table/snapshot-refs.js';
import { copyWriteRow } from '../rows/copy.js';
import {
  assertWritableMetadata,
  fileChangeSummary,
  fileIdentity,
  unusedDeletesAfterRemovingFiles,
  writeDataFiles,
  type PreparedChange,
} from '../index.js';

export { positionDeleteSummary } from './summary.js';
export type {
  DeleteOptions,
  PositionDelete,
  PositionDeleteOptions,
  PredicateDeleteOptions,
  RowDeleteOptions,
} from './types.js';
export { prepareDeletionVectors } from './vectors.js';

function deleteBranch(table: TableMetadata, options: DeleteOptions): string {
  const branch = options.branch ?? mainBranch;
  if (branch !== mainBranch && snapshotRef(table, branch)?.type !== 'branch') {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${branch}`);
  }
  return branch;
}

export async function prepareRemoveFiles(
  io: FileIO,
  table: TableMetadata,
  paths: ReadonlySet<string>,
  options: DeleteOptions,
): Promise<PreparedChange | undefined> {
  if (!paths.size) {
    return;
  }
  const ref = deleteBranch(table, options);
  const {
    tasks: planned,
    prior,
    loaded,
  } = await planFilesWithManifests(
    io,
    table,
    { ref, encryption: options.encryption },
    paths,
  );
  const tasks = new Map(planned.map((task) => [task.file.path, task]));
  const removed: ContentFileDescriptor[] = [];
  for (const path of paths) {
    const task = tasks.get(path);
    if (!task) {
      throw new IcebergError('INVALID_ARGUMENT', `No live data file ${path}`);
    }
    removed.push(task.file);
  }
  const deletes = unusedDeletesAfterRemovingFiles(tasks.values(), paths).filter(
    (file) => file.content === FileContent.PositionDeletes,
  );
  const removedIds = new Set([...removed, ...deletes].map(fileIdentity));
  for (const [path, { entries }] of loaded) {
    if (
      !entries.some(
        (entry) =>
          entry.status !== EntryStatus.Deleted &&
          removedIds.has(fileIdentity(entry.file)),
      )
    ) {
      loaded.delete(path);
    }
  }
  const summary = {
    operation: 'delete',
    'deleted-data-files': String(removed.length),
    'deleted-records': String(
      removed.reduce((sum, file) => sum + file.recordCount, 0n),
    ),
    'removed-delete-files': String(deletes.length),
  };
  return {
    groups: [],
    created: [],
    removed: [...removed, ...deletes],
    prior,
    loaded,
    summary,
  };
}

export async function prepareExplicitPositionDeletes(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  input: Iterable<PositionDelete, unknown, unknown>,
  options: PositionDeleteOptions,
  stageLocalFile = false,
): Promise<PreparedChange | undefined> {
  assertWritableMetadata(table, options.encryption);
  if (table['format-version'] < 2) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Row deletes require Iceberg v2 or later',
    );
  }
  if (options.payloadColumns !== undefined && table['format-version'] !== 2) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Position delete row payloads require Iceberg v2',
    );
  }
  const fields =
    options.payloadColumns &&
    deletePayloadFields(schemaFor(table), options.payloadColumns);
  if (fields) {
    assertUnprotectedDeleteFields(table, fields);
  }
  const rows: PositionPayloadRows = new Map();
  const branch = deleteBranch(table, options);
  const tasks = new Map(
    (
      await planFiles(io, table, {
        ref: branch,
        encryption: options.encryption,
      })
    ).map((task) => [task.file.path, task]),
  );
  const positions: Positions = new Map();
  for (const { path, position: inputPosition, row } of input) {
    options.signal?.throwIfAborted();
    const task = tasks.get(path);
    const position = asLong(inputPosition, 'row position');
    if (!task || position < 0n || position >= task.file.recordCount) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Invalid position ${position} in ${path}`,
      );
    }
    if (fields) {
      addPositionPayload(
        rows,
        path,
        position,
        copyWriteRow(projectDeletePayload(fields, row)),
      );
    } else if (row !== undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Position delete row payloads require payloadColumns',
      );
    }
    const entry = positions.get(path) ?? { task, values: new Set<bigint>() };
    entry.values.add(position);
    positions.set(path, entry);
  }
  if (!positions.size) {
    return;
  }
  return preparePositionDeletes(io, table, tableLocation, positions, options, {
    stageLocalFile,
    ...(fields && { payload: { fields, rows } }),
  });
}

export async function preparePositionDeletes(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  positions: Positions,
  options: RowDeleteOptions,
  {
    historicalLayouts: plannedLayouts,
    stageLocalFile = false,
    payload,
  }: {
    historicalLayouts?: ReadonlyMap<string, HistoricalPartitionLayout>;
    stageLocalFile?: boolean;
    payload?: PositionDeletePayload;
  } = {},
): Promise<PreparedChange & {
  conflictScope: NonNullable<PreparedChange['conflictScope']>;
}> {
  const encryption = assertWritableMetadata(table, options.encryption);
  const version = table['format-version'];
  if (version < 2) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Row deletes require Iceberg v2 or later',
    );
  }
  if (payload) {
    assertUnprotectedDeleteFields(table, payload.fields);
  }
  if (version >= 3 && options.format !== undefined) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Iceberg v3+ positional deletes use Puffin deletion vectors',
    );
  }
  const specs = partitionSpecsById(table);
  const historicalLayouts =
    version === 4
      ? undefined
      : (plannedLayouts ??
        (await positionDeleteLayouts(io, table, specs, positions, options)));
  if (version >= 3) {
    const removed = await migratePositionDeletes(
      io, table, positions, options,
    );
    const prepared = await prepareDeletionVectors(
      io,
      table,
      tableLocation,
      positions,
      removed,
      {
        operation: 'delete',
        encryption,
        signal: options.signal,
        historicalLayouts,
        stageLocalFile,
        transformResolver: options.transformResolver,
      },
    );
    return {
      ...prepared, conflictScope: { targets: new Set(positions.keys()) },
    };
  }
  const prepared = await preparePositionDeleteFiles(
    io, table, tableLocation, specs, positions, options, historicalLayouts,
    stageLocalFile, payload,
  );
  return { ...prepared, conflictScope: { targets: new Set(positions.keys()) } };
}

export async function preparePredicateDelete(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  where: Predicate,
  options: RowDeleteOptions,
  reportMatches?: (count: bigint) => void,
): Promise<PreparedChange | undefined> {
  assertWritableMetadata(table, options.encryption);
  const branch = deleteBranch(table, options);
  const read: ScanOptions = {
    ref: branch,
    encryption: options.encryption,
    ...(options.orc && { orc: { ...options.orc, missingKey: 'error' } }),
    ...(options.signal && { signal: options.signal }),
  };
  if (!copyOnWrite(table, 'delete')) {
    const schema = schemaFor(table);
    const predicate = bindScanPredicate(schema, where);
    const columns = new Set<string>();
    let readAllColumns = false;
    for (const id of predicate.fieldIds) {
      const field = fieldPath(schema.fields, id)?.[0];
      if (field) {
        columns.add(field.name);
      } else {
        readAllColumns = true;
        break;
      }
    }
    const positions: Positions = new Map();
    // A delete must see every matching row. Evaluate the predicate after the
    // scan so partition and file-statistics pruning cannot omit a data file.
    const scan = scanRowsWithPosition(io, table, {
      ...read,
      ...(readAllColumns ? {} : {
        columns: [...columns].map((name) => [name]),
      }),
    });
    for await (const { task, position, row } of scan) {
      if (predicate.evaluate(row) !== true) {
        continue;
      }
      const entry = positions.get(task.file.path) ?? {
        task,
        values: new Set<bigint>(),
      };
      entry.values.add(position);
      positions.set(task.file.path, entry);
    }
    if (!positions.size) {
      return;
    }
    if (reportMatches) {
      let count = 0n;
      for (const entry of positions.values()) {
        count += BigInt(entry.values.size);
      }
      reportMatches(count);
    }
    const wholeFiles = [...positions.values()].filter(
      ({ task, values }) => BigInt(values.size) === task.file.recordCount,
    );
    if (wholeFiles.length === positions.size) {
      const removed = await prepareRemoveFiles(
        io,
        table,
        new Set(wholeFiles.map(({ task }) => task.file.path)),
        options,
      );
      return removed && {
        ...removed,
        conflictScope: { filter: where },
      };
    }
    const prepared = await preparePositionDeletes(
      io, table, tableLocation, positions, options,
    );
    return {
      ...prepared,
      conflictScope: { ...prepared.conflictScope, filter: where },
    };
  }
  const rewrite = await planRowRewrite(io, table, read, where);
  if (!rewrite) {
    return;
  }
  reportMatches?.(rewrite.files.reduce((sum, file) => sum + file.matches, 0n));
  const predicate = bindPredicate(schemaFor(table), where);
  const lineage = table['format-version'] >= 3;
  const mixed = rewrite.files
    .filter(({ task, matches }) => matches < task.file.recordCount)
    .map(({ task }) => task);
  const surviving = writeRowsFromScan(
    scanRowsForWrite(io, table, { ...read, lineage }, {
      tasks: mixed,
      map: (row) => (predicate.evaluate(row) === true ? undefined : row),
    }),
  );
  const prepared = mixed.length
    ? await writeDataFiles(io, table, tableLocation, surviving, options, {
        preserveLineage: lineage,
        reuseScannedRows: true,
      })
    : undefined;
  const files = prepared?.files ?? [];
  return {
    groups:
      prepared && files.length
        ? [{ content: ManifestContent.Data, spec: prepared.spec, files }]
        : [],
    created: files.map((file) => file.path),
    removed: rewrite.removed,
    summary: fileChangeSummary(
      files,
      rewrite.removed,
      files.length ? 'overwrite' : 'delete',
    ),
    removesRowsOnly: true,
    conflictScope: { filter: where },
  };
}
