import type { WritableFileIO } from '../../../io/files/file-io.js';
import type { Snapshot, TableMetadata } from '../../../metadata/index.js';
import { RowWritePlan, type RowWriteOperation }
  from '../../../write/rows/plan.js';
import {
  loadSnapshotManifests,
} from '../../../manifests/snapshot-manifests.js';
import {
  cleanupFiles, stagedWriteSummary, writeDataFiles,
} from '../../../write/index.js';
import type { ReplacePartitionsOptions, Rows } from '../../../write/index.js';
import { shouldCommitEmpty } from '../../../write/rows/change-input.js';

export async function prepareRowContent(
  io: WritableFileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  plan: RowWritePlan,
  options: ReplacePartitionsOptions,
  created: string[],
  committed: TableMetadata,
) {
  const prior = parent
    ? await loadSnapshotManifests(io, parent, table, options.encryption)
    : [];
  const content = await plan.prepareContent(
    io, table, prior, committed['last-sequence-number'] ?? 0n,
  );
  if (content) {
    return { ...content, stageOnly: options.stageOnly === true, created };
  }
}

export function prepareRowWrite(
  rows: Rows,
  options: ReplacePartitionsOptions,
  operation: RowWriteOperation,
  committed: TableMetadata,
) {
  const staging = stagedWriteSummary(options);
  return async (
    io: WritableFileIO,
    base: TableMetadata,
    parent: Snapshot | undefined,
    root: string,
  ) => {
    const prepared = await writeDataFiles(io, base, root, rows, options);
    if (!prepared.files.length && !shouldCommitEmpty(operation, options)) {
      return;
    }
    const created = prepared.files.map((file) => file.path);
    try {
      const plan = new RowWritePlan(
        prepared,
        operation,
        staging,
        options,
      );
      const content = await prepareRowContent(
        io, base, parent, plan, options, created, committed,
      );
      if (!content) {
        options.signal?.throwIfAborted();
        await cleanupFiles(io, created);
        return;
      }
      return operation === 'partition replacement'
        ? { ...content, replacement: plan }
        : content;
    } catch (error) {
      await cleanupFiles(io, created);
      throw error;
    }
  };
}
