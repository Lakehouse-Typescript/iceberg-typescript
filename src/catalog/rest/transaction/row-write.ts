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
import { snapshotSchemaGuard } from '../../../write/rows/schema-guard.js';

export function prepareRowWrite(
  rows: Rows,
  options: ReplacePartitionsOptions,
  operation: RowWriteOperation,
) {
  options = snapshotSchemaGuard(options);
  const staging = stagedWriteSummary(options);
  return async (
    io: WritableFileIO,
    base: TableMetadata,
    parent: Snapshot | undefined,
    root: string,
  ) => {
    const prepared = await writeDataFiles(io, base, root, rows, options);
    if (!prepared.files.length &&
      (operation !== 'append' || options.commitEmpty !== true)) {
      return;
    }
    const created = prepared.files.map((file) => file.path);
    try {
      const prior = parent
        ? await loadSnapshotManifests(io, parent, base, options.encryption)
        : [];
      const plan = new RowWritePlan(
        prepared,
        operation,
        staging,
        options,
      );
      const content = await plan.prepareContent(io, base, prior);
      if (!content) {
        options.signal?.throwIfAborted();
        await cleanupFiles(io, created);
        return;
      }
      return { ...content, stageOnly: options.stageOnly === true, created };
    } catch (error) {
      await cleanupFiles(io, created);
      throw error;
    }
  };
}
