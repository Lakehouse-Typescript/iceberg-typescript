import type { LocalImports } from '../table/local/imports.js';
import { mainBranch } from '../metadata/schema/values.js';
import { IcebergError } from '../errors.js';
import { collectDataFiles, prepareFileAppend } from './append/file-import.js';
import type { AppendFilesOptions, DataFiles } from './append/index.js';
import { CommitConflictError } from '../commit/errors.js';
import type { FileIO } from '../io/files/file-io.js';
import { EntryStatus, FileContent, ManifestContent }
  from '../manifests/index.js';
import type { ContentFileDescriptor } from '../manifests/index.js';
import { asLong, indexSchema, schemaFor, selectSnapshot }
  from '../metadata/index.js';
import type { LongLike, PartitionSpec, TableMetadata }
  from '../metadata/index.js';
import { assertExternalDataFilesAllowed } from '../orc/table-encryption.js';
import { bindPredicate } from '../predicate/index.js';
import type { Predicate } from '../predicate/index.js';
import {
  identityPartitionValues,
  isDirectColumnPredicate,
  manifestPredicatesMatch,
  matchesIdentityPartition,
  partitionPredicatesMatch,
} from '../scan/planning/file-match.js';
import {
  changedSourceTypes,
  dataPruning,
} from '../scan/planning/manifest-pruning.js';
import { planFilesWithManifests } from '../scan/planning/file-plans.js';
import { snapshotRef } from '../table/snapshot-refs.js';
import {
  appendSummary,
  assertWritableMetadata,
  fileChangeSummary,
  fileIdentity,
  unusedDeletesAfterRemovingFiles,
} from './index.js';
import type { PreparedAppend, PreparedChange } from './index.js';
import type { ContentGroup } from './types.js';
import type { ReplacementFiles } from './partitions/replacement.js';

export interface OverwriteFilesOptions extends Omit<
  AppendFilesOptions,
  'stageOnly' | 'wapId'
> {
  caseSensitive?: boolean;
  /**
   * The expected head of the target branch. Use null for a branch with no head.
   */
  expectedSnapshotId?: LongLike | null | undefined;
  /**
   * Require metadata proof that all rows in each added file match the overwrite
   * filter. Defaults to true.
   */
  validateAddedFiles?: boolean;
}

function overwriteMatcher(
  table: TableMetadata,
  where: Predicate | true,
  caseSensitive: boolean | undefined,
) {
  if (where === true) {
    return () => true;
  }
  const schema = schemaFor(table);
  const predicate = bindPredicate(schema, where, false, caseSensitive);
  const fields = indexSchema(schema);
  const changed = changedSourceTypes(table, schema);
  const direct = isDirectColumnPredicate(where);
  const pruning = dataPruning(
    table, schema, where, caseSensitive, undefined, () => changed,
  );
  return (
    file: ContentFileDescriptor,
    spec: PartitionSpec,
  ): boolean | undefined => {
    const identity = matchesIdentityPartition(
      predicate,
      schema,
      identityPartitionValues(spec, file.partition),
      changed,
    );
    if (identity !== undefined) {
      return identity;
    }
    if (!pruning.file(file, spec)) {
      return false;
    }
    if (
      direct &&
      (partitionPredicatesMatch(
        predicate,
        spec,
        file.partition,
        fields,
        changed,
      ) ||
        manifestPredicatesMatch(file, predicate, undefined, fields))
    ) {
      return true;
    }
  };
}

function validateOverwriteAdditions(
  groups: Awaited<ReturnType<typeof prepareFileAppend>>['groups'] | undefined,
  matches: ReturnType<typeof overwriteMatcher>,
): void {
  for (const { spec, files } of groups ?? []) {
    for (const file of files) {
      if (matches(file, spec) !== true) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Cannot prove that all rows in added data file match the ' +
            'overwrite filter: ' +
            file.path,
        );
      }
    }
  }
}

function overwriteParent(
  table: TableMetadata,
  ref: string,
  expectedSnapshotId: OverwriteFilesOptions['expectedSnapshotId'],
) {
  if (ref !== mainBranch && snapshotRef(table, ref)?.type !== 'branch') {
    throw new IcebergError('INVALID_ARGUMENT', 'Unknown branch ' + ref);
  }
  const parent = selectSnapshot(table, { ref });
  if (expectedSnapshotId !== undefined) {
    const expected =
      expectedSnapshotId === null
        ? null
        : asLong(expectedSnapshotId, 'expected snapshot ID');
    if (expected !== (parent?.['snapshot-id'] ?? null)) {
      throw new CommitConflictError('Overwrite branch head changed');
    }
  }
  return parent;
}

async function captureOverwriteTargets(
  io: FileIO,
  table: TableMetadata,
  where: Predicate | true,
  options: OverwriteFilesOptions,
) {
  const ref = options.branch ?? mainBranch;
  const parent = overwriteParent(table, ref, options.expectedSnapshotId);
  const matches = overwriteMatcher(table, where, options.caseSensitive);
  const removed: ContentFileDescriptor[] = [];
  const capture = await planFilesWithManifests(
    io,
    table,
    { ref, encryption: options.encryption },
    (file, spec) => {
      options.signal?.throwIfAborted();
      const match = matches(file, spec);
      if (match === false) {
        return false;
      }
      if (match === undefined) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'Cannot prove that all rows in data file match the overwrite ' +
            'filter: ' +
            file.path,
        );
      }
      removed.push(file);
      return true;
    },
  );
  return { ...capture, matches, removed, parent };
}

function finishFileOverwrite(
  capture: Awaited<ReturnType<typeof captureOverwriteTargets>>,
  where: Predicate | true,
  groups: ContentGroup[],
  additions: ContentFileDescriptor[],
  options: OverwriteFilesOptions,
  validateAdditions = true,
  watched?: ReplacementFiles,
): PreparedChange | undefined {
  if (validateAdditions) {
    validateOverwriteAdditions(groups, capture.matches);
  }
  if (!groups.length && !capture.removed.length) {
    return;
  }

  const removedPaths = new Set(capture.removed.map((file) => file.path));
  if (watched) {
    for (const task of capture.tasks) {
      if (removedPaths.has(task.file.path)) {
        watched.add(task);
        // Shared deletes can affect replaced rows and remain live elsewhere.
        for (const deletion of task.deletes) {
          watched.add(deletion);
        }
      }
    }
  }
  const deletes = unusedDeletesAfterRemovingFiles(
    capture.tasks,
    removedPaths,
  ).filter((file) => file.content === FileContent.PositionDeletes);
  const removed = [...capture.removed, ...deletes];
  const removedIds = new Set(removed.map(fileIdentity));
  for (const [path, { entries }] of capture.loaded) {
    if (
      !entries.some(
        (entry) =>
          entry.status !== EntryStatus.Deleted &&
          removedIds.has(fileIdentity(entry.file)),
      )
    ) {
      capture.loaded.delete(path);
    }
  }
  const summary = removed.length
    ? fileChangeSummary(
        additions,
        removed,
        additions.length ? 'overwrite' : 'delete',
      )
    : appendSummary(additions);
  return {
    groups,
    created: [],
    removed,
    prior: capture.prior,
    loaded: capture.loaded,
    summary,
    conflictScope: {
      filter: where,
      ...(options.caseSensitive !== undefined && {
        caseSensitive: options.caseSensitive,
      }),
      ...(options.expectedSnapshotId !== undefined && { fixedHead: true }),
    },
  };
}

/** Prepare overwrite content from rows already written to files. */
export async function prepareWrittenFileOverwrite(
  io: FileIO,
  table: TableMetadata,
  where: Predicate | true,
  written: PreparedAppend,
  options: OverwriteFilesOptions,
  watched: ReplacementFiles | undefined,
): Promise<PreparedChange | undefined> {
  options.signal?.throwIfAborted();
  assertWritableMetadata(table, options.encryption);
  const capture = await captureOverwriteTargets(io, table, where, options);
  const groups: ContentGroup[] = written.files.length
    ? [{
        content: ManifestContent.Data,
        files: written.files,
        spec: written.spec,
      }]
    : [];
  return finishFileOverwrite(
    capture, where, groups, written.files, options, true, watched,
  );
}

export async function prepareFileOverwrite(
  io: FileIO,
  table: TableMetadata,
  where: Predicate,
  files: DataFiles,
  options: OverwriteFilesOptions,
  imports?: LocalImports,
): Promise<PreparedChange | undefined> {
  options.signal?.throwIfAborted();
  assertWritableMetadata(table, options.encryption);
  const capture = await captureOverwriteTargets(io, table, where, options);

  const descriptors = await collectDataFiles(table, files, options.signal);
  if (descriptors.length) {
    assertExternalDataFilesAllowed(table);
  }
  const addition = descriptors.length
    ? await prepareFileAppend(
        io, table, capture.parent, descriptors, options, { imports },
      )
    : undefined;
  const additions = addition?.additions ?? [];
  return finishFileOverwrite(
    capture,
    where,
    addition?.groups ?? [],
    additions,
    options,
    options.validateAddedFiles ?? true,
  );
}
