import {
  hasLegacySpecs, recoverLegacySpecs,
} from '../../manifests/legacy-specs.js';
import type { Row } from '../../rows/index.js';
import { IcebergError } from '../../errors.js';
import { isDeepStrictEqual } from 'node:util';
import { identifierFields } from '../../metadata/schema/constraints.js';
import { withReadSignal } from '../../io/files/file-io.js';
import { withReadBudget } from '../../io/read/budget.js';
import type { FileIO } from '../../io/files/file-io.js';
import {
  columnPath,
  fieldPath,
  nestedValue,
} from '../../metadata/schema/fields.js';
import type { ColumnReference } from '../../metadata/schema/fields.js';
import type { IncrementalAppendScanOptions } from './incremental.js';
import { fileIdentity } from '../../manifests/index.js';
import {
  snapshotsById, lineageFields, schemaFor,
} from '../../metadata/index.js';
import type { Schema, TableMetadata } from '../../metadata/index.js';
import { bindScanPredicate } from '../../predicate/index.js';
import { equalKey } from '../../deletes/equality-key-index.js';
import { projectedFields, projectRow } from '../output/index.js';
import { planSnapshotFiles } from '../planning/snapshot-plan.js';
import type { FileScanTask, PlannedFile } from '../planning/index.js';
import type { ScanReadRestrictions } from '../tasks/processing.js';
import { cancellableScan, scanPlannedRowsWithPosition } from '../index.js';
import type { PositionedRow } from '../index.js';
import { changePlanning, limitChangelogEntries } from './changelog-options.js';

export interface ChangelogScanOptions extends IncrementalAppendScanOptions {
  /**
   * Maximum entries emitted after diffing and filters. Each update image
   * counts separately.
   */
  limit?: IncrementalAppendScanOptions['limit'];
  /** Logical scans match carry-overs by value and, with lineage, row ID. */
  mode?: 'logical' | 'file';
  computeUpdates?: boolean;
  identifierColumns?: readonly ColumnReference[];
}

type RowImage = { type: 'INSERT' | 'DELETE'; row: Row };
type ChangeImage = {
  type: RowImage['type'] | 'UPDATE_BEFORE' | 'UPDATE_AFTER';
  row: Row;
};

export interface ChangelogEntry extends ChangeImage {
  snapshotId: bigint;
  ordinal: number;
}

interface FileChanges {
  removed: FileScanTask[];
  added: FileScanTask[];
  modified: [before: FileScanTask, after: FileScanTask][];
}

type ReadRows = (
  tasks: readonly FileScanTask[],
) => AsyncGenerator<PositionedRow, void, unknown>;

function fileGeneration(task: PlannedFile): string {
  return JSON.stringify([
    fileIdentity(task.file),
    task.specId,
    String(task.dataSequenceNumber),
    String(task.fileSequenceNumber),
  ]);
}

function baseGeneration(task: FileScanTask): string {
  return JSON.stringify([
    fileIdentity(task.file),
    task.specId,
    String(task.fileSequenceNumber),
  ]);
}

function sameOverlay(before: FileScanTask, after: FileScanTask): boolean {
  const left = before.file.columnFiles;
  const right = after.file.columnFiles;
  return left === right || isDeepStrictEqual(left, right);
}

function retainsDeletes(before: FileScanTask, after: FileScanTask): boolean {
  const deletes = new Set(after.deletes.map(fileGeneration));
  return before.deletes.every((file) => deletes.has(fileGeneration(file)));
}

function fileChanges(
  before: readonly FileScanTask[],
  after: readonly FileScanTask[],
): FileChanges {
  const next = new Map(after.map((task) => [fileGeneration(task), task]));
  const overlays =
    before.some((task) => task.file.columnFiles?.length) ||
    after.some((task) => task.file.columnFiles?.length)
      ? new Map(after.map((task) => [baseGeneration(task), task]))
      : undefined;
  const removed: FileScanTask[] = [];
  const modified: FileChanges['modified'] = [];
  for (const task of before) {
    const key = fileGeneration(task);
    let current = next.get(key);
    if (!current && overlays) {
      const base = overlays.get(baseGeneration(task));
      if (
        base &&
        (task.file.columnFiles?.length || base.file.columnFiles?.length) &&
        next.has(fileGeneration(base))
      ) {
        current = base;
      }
    }
    if (!current) {
      removed.push(task);
      continue;
    }
    next.delete(fileGeneration(current));
    if (
      !sameOverlay(task, current) ||
      task.deletes.length !== current.deletes.length ||
      !retainsDeletes(task, current)
    ) {
      modified.push([task, current]);
    }
  }
  return { removed, modified, added: [...next.values()] };
}

async function* visibilityChanges(
  read: ReadRows,
  before: FileScanTask,
  after: FileScanTask,
): AsyncGenerator<RowImage, void, unknown> {
  const comparesValues = !sameOverlay(before, after);
  const previous = read([before]);
  const current = read([after]);
  try {
    let [left, right] = await Promise.all([previous.next(), current.next()]);
    while (!left.done || !right.done) {
      if (
        !left.done &&
        (right.done || left.value.position < right.value.position)
      ) {
        yield { type: 'DELETE', row: left.value.row };
        left = await previous.next();
      } else if (
        !right.done &&
        (left.done || right.value.position < left.value.position)
      ) {
        yield { type: 'INSERT', row: right.value.row };
        right = await current.next();
      } else {
        if (
          comparesValues &&
          !left.done &&
          !right.done &&
          equalKey([left.value.row]) !== equalKey([right.value.row])
        ) {
          yield { type: 'DELETE', row: left.value.row };
          yield { type: 'INSERT', row: right.value.row };
        }
        [left, right] = await Promise.all([previous.next(), current.next()]);
      }
    }
  } finally {
    await Promise.allSettled([
      previous.return(undefined),
      current.return(undefined),
    ]);
  }
}

async function* allRows(
  read: ReadRows,
  tasks: readonly FileScanTask[],
  type: RowImage['type'],
): AsyncGenerator<RowImage, void, unknown> {
  for await (const { row } of read(tasks)) {
    yield { type, row };
  }
}

async function* fileImages(
  changes: FileChanges,
  read: ReadRows,
): AsyncGenerator<RowImage, void, unknown> {
  yield* allRows(read, changes.removed, 'DELETE');
  const inserted: RowImage[] = [];
  for (const [before, after] of changes.modified) {
    for await (const image of visibilityChanges(read, before, after)) {
      if (image.type === 'DELETE') {
        yield image;
      } else {
        inserted.push(image);
      }
    }
  }
  yield* inserted;
  yield* allRows(read, changes.added, 'INSERT');
}

async function* logicalImages(
  changes: FileChanges,
  read: ReadRows,
  keyFor: (row: Row) => string,
): AsyncGenerator<RowImage, void, unknown> {
  const hasOnlyDeletes =
    !changes.added.length &&
    changes.modified.every(
      ([before, after]) =>
        sameOverlay(before, after) && retainsDeletes(before, after),
    );
  if (hasOnlyDeletes || (!changes.modified.length && !changes.removed.length)) {
    yield* fileImages(changes, read);
    return;
  }
  const additions = new Map<string, Row[]>();
  const add = (row: Row): void => {
    const key = keyFor(row);
    const queue = additions.get(key) ?? [];
    queue.push(row);
    additions.set(key, queue);
  };
  const carryOver = (row: Row): boolean => {
    const key = keyFor(row);
    const queue = additions.get(key);
    if (!queue) {
      return false;
    }
    queue.pop();
    if (!queue.length) {
      additions.delete(key);
    }
    return true;
  };
  for await (const { row } of read(changes.added)) {
    add(row);
  }
  const hidden: RowImage[] = [];
  for (const [before, after] of changes.modified) {
    for await (const image of visibilityChanges(read, before, after)) {
      if (image.type === 'DELETE') {
        hidden.push(image);
      } else {
        add(image.row);
      }
    }
  }
  for await (const image of allRows(read, changes.removed, 'DELETE')) {
    if (!carryOver(image.row)) {
      yield image;
    }
  }
  for (const image of hidden) {
    if (!carryOver(image.row)) {
      yield image;
    }
  }
  for (const rows of additions.values()) {
    for (const row of rows) {
      yield { type: 'INSERT', row };
    }
  }
}

function updateKey(
  table: TableMetadata,
  schema: Schema,
  options: ChangelogScanOptions,
): ((row: Row) => string) | undefined {
  if (!(options.computeUpdates ?? options.identifierColumns !== undefined)) {
    return;
  }
  if (options.mode === 'file') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Changelog updates require logical mode',
    );
  }
  const paths = options.identifierColumns
    ? options.identifierColumns.map((column) =>
        columnPath(schema.fields, column, options.caseSensitive),
      )
    : identifierFields(table, schema)?.map((id) =>
        fieldPath(schema.fields, id),
      );
  if (!paths?.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Changelog updates require identifier columns',
    );
  }
  const seen = new Set<number>();
  const identifiers = paths.map((path) => {
    const field = path?.at(-1);
    if (
      !path ||
      !field ||
      typeof field.type !== 'string' ||
      seen.has(field.id)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Changelog identifiers must be distinct primitive columns',
      );
    }
    seen.add(field.id);
    return path;
  });
  return (row) => equalKey(identifiers.map((path) => nestedValue(row, path)));
}

async function* updateImages(
  images: AsyncIterable<RowImage, void, unknown>,
  keyFor: (row: Row) => string,
): AsyncGenerator<ChangeImage, void, unknown> {
  const ordered: { key: string; image: RowImage }[] = [];
  const groups = new Map<
    string,
    { before?: Row; after?: Row; duplicate: boolean }
  >();
  for await (const image of images) {
    const key = keyFor(image.row);
    ordered.push({ key, image });
    let group = groups.get(key);
    if (!group) {
      groups.set(key, (group = { duplicate: false }));
    }
    const side = image.type === 'DELETE' ? 'before' : 'after';
    if (group[side]) {
      group.duplicate = true;
    } else {
      group[side] = image.row;
    }
  }
  for (const group of groups.values()) {
    if (group.before && group.after && group.duplicate) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot compute changelog updates for duplicate identifier ' +
          'values in one snapshot',
      );
    }
  }
  for (const { key, image } of ordered) {
    const group = groups.get(key);
    if (!group?.before || !group.after) {
      yield image;
    } else if (image.type === 'DELETE') {
      yield { type: 'UPDATE_BEFORE', row: group.before };
      yield { type: 'UPDATE_AFTER', row: group.after };
    }
  }
}

export function scanChanges(
  io: FileIO,
  table: TableMetadata,
  options: ChangelogScanOptions = {},
  restrictions?: ScanReadRestrictions,
): AsyncGenerator<ChangelogEntry, void, unknown> {
  return cancellableScan(options, (settings) =>
    limitChangelogEntries(
      scanChangeSnapshots(
        withReadSignal(
          withReadBudget(io, settings.readLimits?.inFlightReadBytes),
          settings.signal,
        ),
        table,
        settings,
        restrictions,
      ),
      settings.limit,
      settings.signal,
    ),
  );
}

async function changeRange(
  table: TableMetadata,
  options: ChangelogScanOptions,
  signal: AbortSignal | undefined,
) {
  const { selectIncrementalSnapshots } = await import('./incremental.js');
  signal?.throwIfAborted();
  const snapshots = selectIncrementalSnapshots(table, options);
  const first = snapshots.find(
    (snapshot) => snapshot.summary?.operation !== 'replace',
  );
  if (!first) {
    return;
  }
  const byId = snapshotsById(table);
  const boundary = first['parent-snapshot-id'];
  if (boundary !== undefined && !byId.has(boundary)) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Changelog requires the retained parent snapshot ${boundary}`,
    );
  }
  const mode = options.mode ?? 'logical';
  return { snapshots, byId, mode };
}

async function* scanChangeSnapshots(
  io: FileIO,
  table: TableMetadata,
  options: ChangelogScanOptions,
  restrictions?: ScanReadRestrictions,
): AsyncGenerator<ChangelogEntry, void, unknown> {
  if (hasLegacySpecs(table)) {
    table = await recoverLegacySpecs(io, table, options);
  }
  const { columns, filter, limit: _limit, ...readOptions } = options;
  const { signal } = readOptions;
  signal?.throwIfAborted();
  const range = await changeRange(table, options, signal);
  if (!range) {
    return;
  }
  const { snapshots, byId, mode } = range;

  const schema = schemaFor(table);
  const updateKeyFor = updateKey(table, schema, options);
  const updatePredicate =
    updateKeyFor && options.where
      ? bindScanPredicate(
          schema,
          options.where,
          false,
          options.caseSensitive,
          options.functions,
        )
      : undefined;
  const projection = projectedFields(schema, columns, options.caseSensitive);
  const lineage = options.lineage
    ? lineageFields(schema.fields, table['format-version'])
    : [];
  const output = [...projection, ...lineage];
  const planning = changePlanning(
    options, readOptions, Boolean(restrictions), Boolean(updateKeyFor),
  );
  // Equal values can belong to distinct rows after a rewrite.
  const identity = [...schema.fields, ...lineage.slice(0, 1)];
  const keyFor = (row: Row): string =>
    equalKey(identity.map((field) => row[field.name]));
  let before: FileScanTask[] | undefined;
  let ordinal = 0;
  for (const snapshot of snapshots) {
    signal?.throwIfAborted();
    if (snapshot.summary?.operation === 'replace') {
      before = undefined;
      continue;
    }
    const parent =
      snapshot['parent-snapshot-id'] === undefined
        ? undefined
        : byId.get(snapshot['parent-snapshot-id']);
    before ??= parent
      ? await planSnapshotFiles(io, table, parent, schema, planning)
      : [];
    const after = await planSnapshotFiles(
      io,
      table,
      snapshot,
      schema,
      planning,
    );
    const files = fileChanges(before, after);
    const equalitySnapshots = parent ? [snapshot, parent] : [snapshot];
    const read: ReadRows = (tasks) =>
      scanPlannedRowsWithPosition(
        io,
        table,
        schema,
        readOptions,
        tasks,
        restrictions,
        equalitySnapshots,
      );
    const baseImages =
      mode === 'file'
        ? fileImages(files, read)
        : logicalImages(files, read, keyFor);
    const images = updateKeyFor
      ? updateImages(baseImages, updateKeyFor)
      : baseImages;
    for await (const { type, row } of images) {
      signal?.throwIfAborted();
      if (updatePredicate && updatePredicate.evaluate(row) !== true) {
        continue;
      }
      const keep = !filter || filter(row);
      signal?.throwIfAborted();
      if (!keep) {
        continue;
      }
      yield {
        type,
        snapshotId: snapshot['snapshot-id'],
        ordinal,
        row: projectRow(row, output),
      };
    }
    before = after;
    ordinal++;
  }
  signal?.throwIfAborted();
}
