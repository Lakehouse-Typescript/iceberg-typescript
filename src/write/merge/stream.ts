import type { ScalarKey } from '../../deletes/equality-key-index.js';
import { IcebergError } from '../../errors.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { MergeOptions, MergeResult } from './index.js';
import type { Row } from '../../rows/index.js';
import type { Schema, TableMetadata } from '../../metadata/index.js';
import { bindPredicate, type Predicate } from '../../predicate/index.js';
import { writeRowsFromScan, type ScanRowsItem } from '../../rows/batches.js';
import { copyPatchedRow, patchScannedRow } from '../rows/rewrite.js';
import {
  recordPosition,
  type PositionsByFile,
} from '../../deletes/positions.js';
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
import {
  checkValue,
  checkedValues,
  type MergeKey,
  type MergeSourceIndex,
  type SourceRow,
} from './source.js';

export interface MergeRows {
  io: WritableFileIO;
  table: TableMetadata;
  schema: Schema;
  options: MergeOptions;
  keys: readonly MergeKey[];
  keyForTarget: (row: Row) => ScalarKey;
  source: MergeSourceIndex;
  fields: ReadonlySet<string>;
  rewrite: boolean;
  sequence: string | undefined;
  timestamp: string | undefined;
  read: ScanOptions;
  where: Predicate | undefined;
}

export type MergePositions = PositionsByFile;

interface MergeChange extends Omit<PositionedRow, 'row'> {
  row: Row | null;
}

function wholeFileTask(task: FileScanTask): FileScanTask {
  const fullTask = { ...task };
  delete fullTask.residual;
  delete fullTask.range;
  return fullTask;
}

function sourceMatches(
  source: MergeSourceIndex,
  key: ScalarKey,
): Iterable<SourceRow, void, unknown> {
  return source.matches?.(key) ?? source.get(key) ?? [];
}

function matchedEntry(
  entries: Iterable<SourceRow, void, unknown>,
  options: MergeOptions,
  target?: () => Row,
): SourceRow | undefined {
  const onMatch = options.onMatch;
  let targetRow: Row | undefined;
  let first: SourceRow | undefined;
  for (const entry of entries) {
    if (onMatch && target && !onMatch((targetRow ??= target()), entry.row)) {
      continue;
    }
    if (first && options.whenMatched !== null) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'MERGE cardinality violation: duplicate source keys match one target ' +
          'row',
      );
    }
    first ??= entry;
    entry.matched = true;
  }
  return first;
}

function mergeActions({
  io,
  table,
  schema,
  options,
  keyForTarget,
  source,
  fields,
  sequence,
  timestamp,
  read,
  where,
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
      const candidates = sourceMatches(source, keyForTarget(row));
      const entry = matchedEntry(
        candidates,
        options,
        options.onMatch
          ? () => copyWriteRow(projectRow(row, schema.fields))
          : undefined,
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
      yield {
        task,
        position,
        row: copyPatchedRow(row, patch, sequence, timestamp),
      };
    }
  }

  async function* insertedRows(): AsyncGenerator<Row, void, unknown> {
    if (options.whenNotMatched === null) {
      return;
    }
    for (const entry of source.rows()) {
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

  return { preparePatch, changedRows, insertedRows };
}

export async function planMergeRows(context: MergeRows) {
  const {
    io,
    table,
    options,
    keys,
    source,
    keyForTarget,
    rewrite,
    read,
    where,
  } = context;
  const actions = mergeActions(context);
  const { preparePatch } = actions;
  const defaultUpdate =
    options.whenMatched === undefined && !options.whenNotMatchedBySource;
  const keyOnly =
    (defaultUpdate && rewrite) ||
    (options.whenMatched === null && !options.whenNotMatchedBySource);
  const matching =
    keyOnly && !options.onMatch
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
            const entry = matchedEntry(
              sourceMatches(source, keyForTarget(row)),
              options,
            );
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

  const removed: ContentFileDescriptor[] = (matching ?? []).map(
    ({ file }) => file,
  );
  if (matching?.some(({ deletes }) => deletes.length)) {
    for (const file of unusedDeletesAfterRemovingFiles(
      await planFiles(io, table, read),
      new Set(removed.map(({ path }) => path)),
    )) {
      removed.push(file);
    }
  }

  const output = mergeOutput(context, actions, {
    matching,
    removed,
    positions,
    defaultUpdate,
  });
  return { output, removed, positions, defaultUpdate, keyOnly };
}

interface PlannedMergeRows {
  matching: readonly FileScanTask[] | undefined;
  removed: ContentFileDescriptor[];
  positions: MergePositions;
  defaultUpdate: boolean;
}

function mergeOutput(
  context: MergeRows,
  actions: ReturnType<typeof mergeActions>,
  planned: PlannedMergeRows,
) {
  const { matching, defaultUpdate } = planned;
  return matching || (defaultUpdate && !context.rewrite)
    ? writeRowsFromScan(scannedMergeRows(context, actions, planned))
    : callbackMergeRows(context, actions, planned);
}

async function* scannedMergeRows(
  {
    io,
    table,
    schema,
    read,
    where,
    source,
    keyForTarget,
    sequence,
    timestamp,
    options,
  }: MergeRows,
  { insertedRows, preparePatch }: ReturnType<typeof mergeActions>,
  { matching, positions }: PlannedMergeRows,
): AsyncGenerator<ScanRowsItem, void, unknown> {
  if (matching) {
    if (matching.length) {
      const predicate = where ? bindPredicate(schema, where) : undefined;
      yield* scanRowsForWrite(io, table, read, {
        tasks: matching.map(wholeFileTask),
        map(row) {
          if (predicate && predicate.evaluate(row) !== true) {
            return row;
          }
          const [entry] = sourceMatches(source, keyForTarget(row));
          return entry?.patchKeys
            ? patchScannedRow(
                row,
                entry.row,
                entry.patchKeys,
                sequence,
                timestamp,
              )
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
          const projectTarget = options.onMatch
            ? () => copyWriteRow(projectRow(row, schema.fields))
            : undefined;
          const entry = matchedEntry(
            sourceMatches(source, keyForTarget(row)),
            options,
            projectTarget,
          );
          if (!entry) {
            return;
          }
          const updated = patchScannedRow(
            row,
            entry.row,
            preparePatch(entry),
            sequence,
            timestamp,
          );
          recordPosition(positions, task, position);
          return updated;
        },
      },
    );
  }
  yield* insertedRows();
}

async function* callbackMergeRows(
  { io, table, read, rewrite }: MergeRows,
  { insertedRows, changedRows }: ReturnType<typeof mergeActions>,
  { removed, positions }: PlannedMergeRows,
): AsyncGenerator<Row, void, unknown> {
  if (rewrite) {
    let task: FileScanTask | undefined;
    let changes = new Map<bigint, Row | null>();
    let removedDeletes = false;
    async function* rewriteFile(): AsyncGenerator<Row, void, unknown> {
      if (!task) {
        return;
      }
      // Include unchanged rows when rewriting the file.
      removed.push(task.file);
      removedDeletes ||= task.deletes.length > 0;
      for await (const { position, row } of scanRowsWithPosition(
        io,
        table,
        read,
        [wholeFileTask(task)],
      )) {
        const replacement = changes.get(position);
        if (replacement !== null) {
          yield replacement ?? row;
        }
      }
    }
    // Scans emit files in order, keeping one file's changes in memory.
    for await (const change of changedRows()) {
      if (task && task.file.path !== change.task.file.path) {
        yield* rewriteFile();
        changes = new Map();
      }
      task = change.task;
      changes.set(
        change.position,
        change.row === null ? null : copyWriteRow(change.row),
      );
    }
    yield* rewriteFile();
    if (removedDeletes) {
      for (const file of unusedDeletesAfterRemovingFiles(
        await planFiles(io, table, read),
        new Set(removed.map(({ path }) => path)),
      )) {
        removed.push(file);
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
