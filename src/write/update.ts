import { mainBranch } from '../metadata/schema/values.js';
import { ManifestContent } from '../manifests/wire.js';
import { recordPosition, type PositionsByFile } from '../deletes/positions.js';
import { IcebergError } from '../errors.js';
import { preparePositionDeletes } from './delete/index.js';
import { lineageFields, schemaFor, storedSnapshotRef }
  from '../metadata/index.js';
import type { Schema, TableMetadata } from '../metadata/index.js';
import type { OrcKeyOptions } from '../orc/read/encryption.js';
import { orcTablePolicy } from '../orc/table-encryption.js';
import { bindPredicate } from '../predicate/index.js';
import type { Predicate } from '../predicate/index.js';
import { writeRowsFromScan } from '../rows/batches.js';
import {
  copyOnWrite, copyPatchedRow, patchScannedRow, planRowRewrite,
} from './rows/rewrite.js';
import type { WritableFileIO } from '../io/files/file-io.js';
import type { ScanOptions } from '../scan/planning/options.js';
import {
  scanRowsForWrite,
  scanRowsFromSnapshotTasks,
  scanRowsWithPosition,
} from '../scan/index.js';
import { prepareColumnFileUpdate } from './column-files/index.js';
import {
  assertWritableMetadata,
  cleanupFiles,
  fileChangeSummary,
  writeDataFiles,
} from './index.js';
import type { AppendOptions, PreparedChange } from './index.js';
import { awaitWithSignal } from '../runtime/abort.js';

type RowPatch = Readonly<Record<string, unknown>>;
type UpdateCallback = (row: RowPatch) => RowPatch | Promise<RowPatch>;
export type RowUpdate = RowPatch | UpdateCallback;
export interface UpdateOptions extends Omit<
  AppendOptions,
  'stageOnly' | 'wapId'
> {
  /** Overrides the table retry setting. A callback may run again. */
  retries?: number;
  orc?: OrcKeyOptions;
  /**
   * Use row-aligned column files for eligible draft v4 updates. Defaults to
   * Parquet unless format is set.
   */
  columnFiles?: boolean;
}

function prepareRowPatch(
  schema: Schema,
  update: RowUpdate,
  signal: AbortSignal | undefined,
) {
  const names = schema.fields.map((field) => field.name);
  const columns = new Map(schema.fields.map((field) => [field.name, field]));
  const validatePatch = (patch: RowPatch): RowPatch => {
    const entries = Object.entries(patch);
    if (!entries.length) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'An update patch must contain at least one column',
      );
    }
    for (const [name, value] of entries) {
      if (!columns.has(name)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Unknown update column ${name}`,
        );
      }
      if (value === undefined) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Undefined update value for ${name}`,
        );
      }
      if (value === null && columns.get(name)?.required) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Required field ${name} cannot be null`,
        );
      }
    }
    return Object.fromEntries(entries);
  };
  const patch =
    typeof update === 'function'
      ? { callback: update }
      : { fixed: structuredClone(validatePatch(update)) };
  async function patchRow(
    callback: UpdateCallback,
    row: RowPatch,
  ): Promise<RowPatch> {
    const input = Object.fromEntries(names.map((name) => [name, row[name]]));
    return validatePatch(
      await awaitWithSignal(callback(structuredClone(input)), signal),
    );
  }
  return { patch, patchRow };
}

interface UpdatedRows extends ReturnType<typeof prepareRowPatch> {
  io: WritableFileIO;
  table: TableMetadata;
  schema: Schema;
  read: ScanOptions;
  where: Predicate;
  lineage: boolean;
  sequence: string | undefined;
  timestamp: string | undefined;
  signal: AbortSignal | undefined;
}

function updatedRows(
  {
    io, table, schema, read, where, lineage, sequence, timestamp,
    patch, patchRow, signal,
  }: UpdatedRows,
  rewrite: Awaited<ReturnType<typeof planRowRewrite>>,
) {
  const positions: PositionsByFile = new Map();
  const rewriteScan = rewrite && {
    predicate: bindPredicate(schema, where),
    tasks: rewrite.files.map(({ task }) => task),
  };


  async function* callbackRows(callback: UpdateCallback) {
    if (rewriteScan) {
      const { predicate, tasks } = rewriteScan;
      for await (const row of scanRowsFromSnapshotTasks(
        io,
        table,
        { ...read, lineage },
        tasks,
      )) {
        signal?.throwIfAborted();
        yield predicate.evaluate(row) === true
          ? copyPatchedRow(
              row, await patchRow(callback, row), sequence, timestamp,
            )
          : row;
      }
      return;
    }
    for await (const { task, position, row } of scanRowsWithPosition(
      io,
      table,
      { ...read, lineage, where },
    )) {
      signal?.throwIfAborted();
      const patch = await patchRow(callback, row);
      recordPosition(positions, task, position);
      yield copyPatchedRow(row, patch, sequence, timestamp);
    }
  }

  function fixedRows(fixed: RowPatch) {
    const patchNames = Object.keys(fixed);
    return writeRowsFromScan(
      scanRowsForWrite(
        io,
        table,
        { ...read, lineage, ...(!rewrite && { where }) },
        {
          ...(rewriteScan && { tasks: rewriteScan.tasks }),
          positioned: !rewrite,
          map(row, task, position) {
            if (rewriteScan && rewriteScan.predicate.evaluate(row) !== true) {
              return row;
            }
            if (!rewrite) {
              recordPosition(positions, task, position);
            }
            return patchScannedRow(row, fixed, patchNames, sequence, timestamp);
          },
        },
      ),
    );
  }
  const rows = patch.callback
    ? callbackRows(patch.callback)
    : fixedRows(patch.fixed);
  const reuseScannedRows =
    patch.fixed !== undefined &&
    Object.values(patch.fixed).every(
      (value) => value === null || typeof value !== 'object',
    );
  return { rows, positions, reuseScannedRows };
}

export async function prepareUpdate(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  where: Predicate,
  update: RowUpdate,
  options: UpdateOptions,
): Promise<PreparedChange | undefined> {
  assertWritableMetadata(table, options.encryption);
  const ref = options.branch ?? mainBranch;
  if (ref !== mainBranch && storedSnapshotRef(table, ref)?.type !== 'branch') {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${ref}`);
  }
  const schema = schemaFor(table);
  const { patch, patchRow } = prepareRowPatch(schema, update, options.signal);
  const lineage = table['format-version'] >= 3;
  const sequence = lineage ? lineageFields(schema.fields)[1].name : undefined;
  const timestamp = table['format-version'] === 4
    ? lineageFields(schema.fields, 4)[2].name : undefined;
  const read: ScanOptions = {
    ref,
    encryption: options.encryption,
    ...(options.orc && { orc: { ...options.orc, missingKey: 'error' } }),
    ...(options.signal && { signal: options.signal }),
  };
  if (options.columnFiles && !options.orcEncryption && !orcTablePolicy(table)) {
    const columns = patch.fixed ? Object.keys(patch.fixed) : undefined;
    const planned = await prepareColumnFileUpdate(
      io,
      table,
      tableLocation,
      where,
      {
        ...(columns && { fixedColumns: columns }),
        apply: async (row) =>
          patch.callback ? patchRow(patch.callback, row) : patch.fixed,
      },
      read,
      options,
    );
    if (planned !== null) {
      return planned;
    }
  }
  const rewriteFiles = copyOnWrite(table, 'update');
  const rewrite = rewriteFiles
    ? await planRowRewrite(io, table, read, where)
    : undefined;
  if (rewriteFiles && !rewrite) {
    return;
  }
  const { rows, positions, reuseScannedRows } = updatedRows(
    {
      io, table, schema, read, where, lineage, sequence, timestamp,
      patch, patchRow, signal: options.signal,
    },
    rewrite,
  );
  const { files, spec } = await writeDataFiles(
    io,
    table,
    tableLocation,
    rows,
    options,
    { preserveLineage: lineage, reuseScannedRows },
  );
  if (!files.length) {
    return;
  }
  const paths = files.map((file) => file.path);
  try {
    if (rewrite) {
      return {
        groups: [{ content: ManifestContent.Data, spec, files }],
        removed: rewrite.removed,
        created: paths,
        // Rows added under the filter after this UPDATE read the table
        // were never updated; a rebase over them must conflict.
        conflictScope: { filter: where },
        summary: fileChangeSummary(files, rewrite.removed, 'overwrite'),
        ...(lineage && { preservesUnchangedRows: true }),
      };
    }
    const deletes = await preparePositionDeletes(
      io,
      table,
      tableLocation,
      positions,
      {
        branch: ref,
        signal: options.signal,
        transformResolver: options.transformResolver,
        ...(options.encryption && { encryption: options.encryption }),
        ...(options.orc && { orc: options.orc }),
      },
    );
    const added = deletes.groups.flatMap((group) => group.files);
    const removed = deletes.removed;
    const summary = fileChangeSummary(files, removed, 'overwrite');
    const addedSize = [...files, ...added].reduce(
      (total, file) => total + (file.contentSize ?? file.fileSize),
      0n,
    );
    return {
      groups: [
        { content: ManifestContent.Data, spec, files }, ...deletes.groups,
      ],
      removed,
      created: [...paths, ...deletes.created],
      conflictScope: { ...deletes.conflictScope, filter: where },
      summary: {
        ...summary,
        ...deletes.summary,
        operation: 'overwrite',
        'added-files-size': String(addedSize),
      },
    };
  } catch (error) {
    await cleanupFiles(io, paths);
    throw error;
  }
}
