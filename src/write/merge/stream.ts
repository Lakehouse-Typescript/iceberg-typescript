import { requiredValue } from '../../required-value.js';
import type { ScalarKey } from '../../deletes/equality-key-index.js';
import { IcebergError } from '../../errors.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { MergeOptions, MergeResult } from './index.js';
import type { Row } from '../../rows/index.js';
import type { Schema, TableMetadata } from '../../metadata/index.js';
import type { Predicate } from '../../predicate/index.js';
import { writeRowsFromScan, type ScanRowsItem } from '../../rows/batches.js';
import { copyPatchedRow, patchScannedRow } from '../rows/rewrite.js';
import { recordPosition, type PositionsByFile }
  from '../../deletes/positions.js';
import type { ScanOptions } from '../../scan/planning/options.js';
import { projectRow } from '../../scan/output/index.js';
import { planFiles } from '../../scan/planning/file-plans.js';
import type { FileScanTask } from '../../scan/planning/index.js';
import {
  matchingFileTasks,
  scanRowsForWrite,
  scanRowsWithPosition,
  type PositionedRow,
} from '../../scan/index.js';
import { awaitWithSignal } from '../../runtime/abort.js';
import { copyWriteRow } from '../rows/copy.js';
import { unusedDeletesAfterRemovingFiles } from '../index.js';
import { checkValue, checkedValues, type MergeKey, type SourceRow }
  from './source.js';

export interface MergeRows {
  io: WritableFileIO;
  table: TableMetadata;
  schema: Schema;
  options: MergeOptions;
  keys: readonly MergeKey[];
  keyForTarget: (row: Row) => ScalarKey;
  source: ReadonlyMap<ScalarKey, SourceRow[]>;
  fields: ReadonlySet<string>;
  rewrite: boolean;
  sequence: string | undefined;
  read: ScanOptions;
  where: Predicate | undefined;
}

export type MergePositions = PositionsByFile;
type MergeReplacements = Map<
  string,
  { task: FileScanTask; rows: Map<bigint, Row | null> }
>;

interface MergeChange extends Omit<PositionedRow, 'row'> {
  row: Row | null;
}

function matchedEntry(
  entries: SourceRow[] | undefined,
  options: MergeOptions,
  target?: Row,
): SourceRow | undefined {
  if (!entries?.length) {
    return;
  }
  const onMatch = options.onMatch;
  const matching = onMatch && target
    ? entries.filter(({ row }) => onMatch(target, row))
    : entries;
  if (!matching.length) {
    return;
  }
  if (
    matching.length > 1 && options.whenMatched !== null &&
    !options.whenMatchedIsUnconditionalDelete
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'MERGE cardinality violation: duplicate source keys match one target row',
    );
  }
  for (const entry of matching) {
    entry.matched = true;
  }
  return matching[0];
}

function mergeActions({
  io, table, schema, options, keyForTarget, source, fields, sequence,
  read, where,
}: MergeRows) {
  function preparePatch(entry: SourceRow): string[] {
    if (entry.patchKeys) {
      return entry.patchKeys;
    }
    const names = Object.keys(entry.row);
    for (const name of names) {
      checkValue(name, entry.row[name], fields, 'merge update');
    }
    entry.patchKeys = names;
    entry.matched = true;
    return names;
  }

  async function* changedRows(): AsyncGenerator<MergeChange, void, unknown> {
    for await (const { task, position, row } of scanRowsWithPosition(
      io,
      table,
      { ...read, ...(where && { where }) },
    )) {
      options.signal?.throwIfAborted();
      const entry = matchedEntry(
        source.get(keyForTarget(row)),
        options,
        copyWriteRow(projectRow(row, schema.fields)),
      );
      let action: MergeResult;
      if (entry) {
        if (options.whenMatched === null) {
          continue;
        }
        action = options.whenMatched
          ? await awaitWithSignal(
              options.whenMatched(
                copyWriteRow(projectRow(row, schema.fields)),
                copyWriteRow(entry.row),
              ),
              options.signal,
            )
          : { action: 'update', values: entry.row };
      } else {
        if (!options.whenNotMatchedBySource) {
          continue;
        }
        action = await awaitWithSignal(
          options.whenNotMatchedBySource(
            copyWriteRow(projectRow(row, schema.fields)),
          ),
          options.signal,
        );
      }
      if (action === undefined) {
        continue;
      }
      const kind = action.action;
      if (kind === 'delete') {
        yield { task, position, row: null };
        continue;
      }
      if (kind !== 'update') {
        throw new IcebergError('INVALID_ARGUMENT', 'Invalid merge action');
      }
      const patch = checkedValues(action.values, fields, 'merge update');
      if (!Object.keys(patch).length) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'A merge update must contain at least one column',
        );
      }
      yield { task, position, row: copyPatchedRow(row, patch, sequence) };
    }
  }

  async function* insertedRows(): AsyncGenerator<Row, void, unknown> {
    if (options.whenNotMatched === null) {
      return;
    }
    for (const entries of source.values()) {
      for (const entry of entries) {
        options.signal?.throwIfAborted();
        if (entry.matched) {
          continue;
        }
        const row = options.whenNotMatched
          ? await awaitWithSignal(
              options.whenNotMatched(copyWriteRow(entry.row)),
              options.signal,
            )
          : entry.row;
        if (row !== undefined) {
          yield checkedValues(row, fields, 'merge insert');
        }
      }
    }
  }

  return { preparePatch, changedRows, insertedRows };
}

export async function planMergeRows(context: MergeRows) {
  const {
    io, table, options, keys, source, keyForTarget, rewrite, read, where,
  } = context;
  const actions = mergeActions(context);
  const { preparePatch, changedRows } = actions;
  const defaultUpdate =
    options.whenMatched === undefined && !options.whenNotMatchedBySource;
  const keyOnly =
    (defaultUpdate && rewrite) ||
    (options.whenMatched === null && !options.whenNotMatchedBySource);
  const matching = keyOnly && !options.onMatch
    ? await matchingFileTasks(
        io,
        table,
        {
          ...read,
          lineage: false,
          columns: keys.map((key) => key.column),
          ...(where && { where }),
        },
        (row) => {
          const entry = matchedEntry(source.get(keyForTarget(row)), options);
          if (!entry) {
            return false;
          }
          if (defaultUpdate) {
            preparePatch(entry);
          }
          return defaultUpdate;
        },
      )
    : undefined;

  const positions: MergePositions = new Map();

  const replacements: MergeReplacements = new Map<string, {
    task: FileScanTask; rows: Map<bigint, Row | null>;
  }>();
  if (!matching && rewrite) {
    for await (const { task, position, row } of changedRows()) {
      const replacement = replacements.get(task.file.path) ?? {
        task,
        rows: new Map<bigint, Row | null>(),
      };
      replacement.rows.set(
        position,
        row === null ? null : copyWriteRow(row),
      );
      replacements.set(task.file.path, replacement);
    }
  }
  const tasks = matching ?? [...replacements.values()].map(({ task }) => task);
  const removed: ContentFileDescriptor[] = tasks.map(({ file }) => file);
  if (tasks.some(({ deletes }) => deletes.length)) {
    removed.push(
      ...unusedDeletesAfterRemovingFiles(
        await planFiles(io, table, read),
        new Set(tasks.map(({ file }) => file.path)),
      ),
    );
  }


  const output = mergeOutput(context, actions, {
    matching, tasks, replacements, positions, defaultUpdate,
  });
  return { output, removed, positions, defaultUpdate, keyOnly };
}

interface PlannedMergeRows {
  matching: readonly FileScanTask[] | undefined;
  tasks: readonly FileScanTask[];
  replacements: MergeReplacements;
  positions: MergePositions;
  defaultUpdate: boolean;
}

function mergeOutput(
  {
    io, table, schema, read, where, source, keyForTarget, sequence, rewrite,
    options,
  }: MergeRows,
  { insertedRows, changedRows, preparePatch }: ReturnType<typeof mergeActions>,
  { matching, tasks, replacements, positions, defaultUpdate }: PlannedMergeRows,
) {
  async function* scannedRows(): AsyncGenerator<ScanRowsItem, void, unknown> {
    if (matching) {
      if (matching.length) {
        yield* scanRowsForWrite(io, table, read, {
          tasks: matching,
          map(row) {
            const [entry] = source.get(keyForTarget(row)) ?? [];
            return entry?.patchKeys
              ? patchScannedRow(row, entry.row, entry.patchKeys, sequence)
              : row;
          },
        });
      }
    } else {
      yield* scanRowsForWrite(
        io,
        table,
        { ...read, ...(where && { where }) },
        {
          positioned: true,
          map(row, task, position) {
            const entry = matchedEntry(
              source.get(keyForTarget(row)),
              options,
              copyWriteRow(projectRow(row, schema.fields)),
            );
            if (!entry) {
              return;
            }
            const updated = patchScannedRow(
              row,
              entry.row,
              preparePatch(entry),
              sequence,
            );
            recordPosition(positions, task, position);
            return updated;
          },
        },
      );
    }
    yield* insertedRows();
  }

  async function* callbackRows(): AsyncGenerator<Row, void, unknown> {
    if (rewrite) {
      for await (const { task, position, row } of scanRowsWithPosition(
        io,
        table,
        read,
        tasks,
      )) {
        const change = requiredValue(
          replacements.get(task.file.path),
          "callbackRows lookup result",
        );
        const replacement = change.rows.get(position);
        if (replacement !== null) {
          yield replacement ?? row;
        }
      }
    } else {
      for await (const { task, position, row } of changedRows()) {
        recordPosition(positions, task, position);
        if (row !== null) {
          yield row;
        }
      }
    }
    yield* insertedRows();
  }

  return matching || defaultUpdate
      ? writeRowsFromScan(scannedRows())
      : callbackRows();
}
