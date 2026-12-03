import { mainBranch } from '../../metadata/schema/values.js';
import { IcebergError } from '../../errors.js';
import type { DeleteOptions } from '../../write/delete/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import { EntryStatus } from '../../manifests/index.js';
import type { ContentFileDescriptor, LoadedManifest }
  from '../../manifests/index.js';
import type { TableMetadata } from '../../metadata/index.js';
import { storedSnapshotRef } from '../../metadata/index.js';
import { planFilesWithManifests } from '../../scan/planning/file-plans.js';
import {
  assertWritableMetadata,
  fileChangeSummary,
  fileIdentity,
} from '../../write/index.js';
import type { PreparedChange } from '../../write/index.js';

export async function prepareRemoveDanglingDeletes(
  io: FileIO,
  table: TableMetadata,
  options: DeleteOptions,
): Promise<PreparedChange | undefined> {
  options.signal?.throwIfAborted();
  assertWritableMetadata(table, options.encryption);
  if (table['format-version'] === 1) {
    return;
  }
  const ref = options.branch ?? mainBranch;
  if (ref !== mainBranch && storedSnapshotRef(table, ref)?.type !== 'branch') {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${ref}`);
  }
  const { tasks, prior, loaded } = await planFilesWithManifests(io, table, {
    ref,
    encryption: options.encryption,
  });
  const used = new Set<string>();
  for (const task of tasks) {
    for (const { file } of task.deletes) {
      used.add(fileIdentity(file));
    }
  }
  const removed: ContentFileDescriptor[] = [];
  const changed = new Map<string, LoadedManifest>();
  for (const [path, manifest] of loaded) {
    options.signal?.throwIfAborted();
    for (const { status, file } of manifest.entries) {
      if (status === EntryStatus.Deleted || used.has(fileIdentity(file))) {
        continue;
      }
      removed.push(file);
      changed.set(path, manifest);
    }
  }
  if (!removed.length) {
    return;
  }
  return {
    groups: [],
    created: [],
    removed,
    loaded: changed,
    prior,
    summary: fileChangeSummary([], removed, 'replace'),
  };
}
