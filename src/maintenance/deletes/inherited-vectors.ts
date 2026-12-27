import { PositionSet } from '../../deletes/position-set.js';
import { mergeDeletionVector, validateDeletionVectorPositions }
  from '../../deletes/deletion-vector.js';
import { encryptionWriter } from '../../encryption/writer-options.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import {
  EntryStatus, fileIdentity, manifestKey,
} from '../../manifests/index.js';
import { ManifestContent } from '../../manifests/wire.js';
import { mainBranch } from '../../metadata/schema/values.js';
import type { TableMetadata } from '../../metadata/index.js';
import { readVector } from '../../scan/deletes.js';
import type { FileScanTask } from '../../scan/planning/index.js';
import { planFilesWithManifests } from '../../scan/planning/file-plans.js';
import { prepareDeletionVectors } from '../../write/delete/vectors.js';
import type { DeleteOptions } from '../../write/delete/types.js';

export async function migrateInheritedVectors(
  io: WritableFileIO,
  table: TableMetadata,
  root: string,
  options: DeleteOptions,
) {
  const { tasks, prior, loaded } = await planFilesWithManifests(io, table, {
    ref: options.branch ?? mainBranch,
    encryption: options.encryption,
  });
  const inherited = new Map(prior.flatMap((manifest) =>
    manifest.content === ManifestContent.Deletes
      ? (loaded.get(manifestKey(manifest))?.entries ?? []).flatMap(
          (entry): [string, typeof entry.file][] =>
            entry.status !== EntryStatus.Deleted &&
              entry.file.format === 'PUFFIN'
              ? [[fileIdentity(entry.file), entry.file]]
              : [],
        )
      : [],
  ));
  if (!inherited.size) {
    return;
  }
  const positions = new Map<
    string, { task: FileScanTask; values: PositionSet }
  >();
  for (const task of tasks) {
    const vector = task.deletes.find(({ file }) =>
      file.format === 'PUFFIN' && inherited.has(fileIdentity(file))
    );
    if (vector) {
      options.signal?.throwIfAborted();
      const bitmap = await readVector(io, vector.file);
      validateDeletionVectorPositions(bitmap, task.file.recordCount);
      const values = new PositionSet();
      mergeDeletionVector(values, bitmap);
      positions.set(task.file.path, { task, values });
    }
  }
  return prepareDeletionVectors(
    io, table, root, positions, [...inherited.values()], {
      operation: 'replace',
      encryption: encryptionWriter(table, options.encryption),
      signal: options.signal,
      transformResolver: options.transformResolver,
    },
  );
}
