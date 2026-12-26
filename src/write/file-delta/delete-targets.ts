import { validateDeletionVectorPositions }
  from '../../deletes/deletion-vector.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { ContentFileDescriptor, HistoricalPartitionLayout }
  from '../../manifests/index.js';
import { readImportedVector } from '../../deletes/puffin-vector.js';
import { IcebergError } from '../../errors.js';
import type { DeletionVector } from '../../deletes/deletion-vector.js';
import {
  FileContent, fileIdentity, referencedPositionDeletePath,
} from '../../manifests/model.js';
import { deletePartitionMismatch } from '../../deletes/applicability.js';
import type { PartitionSpec, TableMetadata } from '../../metadata/index.js';
import { compareValues } from '../../metrics/index.js';
import { readVector } from '../../scan/deletes.js';
import {
  readPositionDeleteEntries,
} from '../../scan/delete-files/positions.js';
import {
  validatePositionDeletePartition,
} from '../../scan/planning/delete-index.js';
import { positionDeleteRecordReader } from '../delete/payload.js';
import { v4VectorDataLocations } from '../../manifests/v4/types.js';
import type { LiveFile, RewriteFilesOptions } from './types.js';
import {
  importedDeletePartition, validateDeleteRecordCount,
} from './delete-descriptor.js';

export interface DeleteTargets {
  live: ReadonlyMap<string, LiveFile>;
  data: ReadonlyMap<string, LiveFile>;
  removed: Map<string, ContentFileDescriptor>;
  newFiles: ReadonlySet<ContentFileDescriptor>;
  vectors: Set<string>;
  replacedPositionDeletes: Map<string, LiveFile>;
  coveredVectors: Set<string>;
  nativeV4: boolean;
  signal: AbortSignal | undefined;
}

export async function placeDeletionVector(
  io: FileIO,
  table: TableMetadata,
  file: ContentFileDescriptor,
  specId: number,
  deleteSequence: bigint | undefined,
  options: RewriteFilesOptions,
  targets: DeleteTargets,
): Promise<boolean> {
  const { data, vectors, nativeV4, newFiles } = targets;
  const target = file.referencedDataFile;
  const item = target && data.get(target);
  if (!target || !item || vectors.has(target)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Missing or duplicate deletion vector target: ${target}`,
    );
  }
  validatePositionDeletePartition(item, { file, specId });
  if (
    !nativeV4 &&
    deleteSequence !== undefined &&
    deleteSequence < item.sequence
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Deletion vector sequence predates its data file',
    );
  }
  vectors.add(target);
  const { reference, vector } = await readImportedVector(
    io,
    file,
    target,
    nativeV4 ? { relativeTo: table.location } : undefined,
  );
  if (nativeV4) {
    v4VectorDataLocations.set(file, reference);
  }
  validateDeletionVectorPositions(vector, item.file.recordCount);
  await validateVectorCoverage(
    io, target, specId, item, vector, options, targets,
  );
  if (nativeV4 && newFiles.has(item.file)) {
    const { contentOffset: offset, contentSize: sizeInBytes } = file;
    if (offset == null || sizeInBytes == null) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Missing deletion vector range',
      );
    }
    item.file.deletionVector = {
      location: file.path,
      offset,
      sizeInBytes,
      cardinality: file.recordCount,
      ...(file.keyMetadata && { keyMetadata: file.keyMetadata }),
    };
    v4VectorDataLocations.set(item.file, reference);
    item.file.tightStats = false;
    return true;
  }
  return false;
}

async function validateVectorCoverage(
  io: FileIO,
  target: string,
  specId: number,
  item: LiveFile,
  vector: DeletionVector,
  options: RewriteFilesOptions,
  { live, removed, replacedPositionDeletes, coveredVectors, signal }:
    DeleteTargets,
): Promise<void> {
  for (const previous of live.values()) {
    const old = previous.file;
    if (
      old.content !== FileContent.PositionDeletes ||
      previous.specId !== specId ||
      previous.sequence < item.sequence
    ) {
      continue;
    }
    if (
      old.referencedDataFile != null &&
      old.referencedDataFile !== target
    ) {
      continue;
    }
    if (old.format === 'PUFFIN' && old.referencedDataFile === target) {
      const previousVector = await readVector(io, old);
      validateDeletionVectorPositions(previousVector, item.file.recordCount);
      for (const pos of previousVector.positions()) {
        if (!vector.has(pos)) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'A replacement vector must preserve deleted rows',
          );
        }
      }
      const id = fileIdentity(old);
      coveredVectors.add(id);
      removed.set(id, old);
    } else if (
      old.format !== 'PUFFIN' && !deletePartitionMismatch(item, previous)
    ) {
      const positions = readPositionDeleteEntries(
        io,
        old,
        options.encryption,
        options.orc,
        { signal, targets: new Set([target]) },
      );
      let matched = false;
      for await (const [, pos] of positions) {
        if (!vector.has(pos)) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'A deletion vector must preserve legacy position deletes',
          );
        }
        matched = true;
      }
      if (matched) {
        replacedPositionDeletes.set(fileIdentity(old), previous);
      }
    }
  }
}

export async function retireReplacedPositionDeletes(
  io: FileIO,
  options: RewriteFilesOptions,
  { live, data, removed, vectors, replacedPositionDeletes, signal }:
    DeleteTargets,
): Promise<void> {
  if (!replacedPositionDeletes.size) {
    return;
  }
  const covered = new Set(vectors);
  for (const [id, deletion] of live) {
    const { file } = deletion;
    if (file.format !== 'PUFFIN' || removed.has(id)) {
      continue;
    }
    const path = file.referencedDataFile;
    const item = path == null ? undefined : data.get(path);
    if (
      path != null && item && item.sequence <= deletion.sequence &&
      !deletePartitionMismatch(item, deletion)
    ) {
      covered.add(path);
    }
  }
  for (const [id, deletion] of replacedPositionDeletes) {
    if (removed.has(id)) {
      continue;
    }
    const { file } = deletion;
    if (referencedPositionDeletePath(file) !== undefined) {
      removed.set(id, file);
      continue;
    }
    const positions = readPositionDeleteEntries(
      io, file, options.encryption, options.orc, { signal },
    );
    let stillUsed = false;
    for await (const [path] of positions) {
      const item = data.get(path);
      if (
        !covered.has(path) && item && item.sequence <= deletion.sequence &&
        !deletePartitionMismatch(item, deletion)
      ) {
        stillUsed = true;
        break;
      }
    }
    if (!stillUsed) {
      removed.set(id, file);
    }
  }
}

export async function validatePositionTargets(
  io: FileIO,
  table: TableMetadata,
  file: ContentFileDescriptor,
  spec: PartitionSpec,
  deleteSequence: bigint | undefined,
  options: RewriteFilesOptions,
  data: ReadonlyMap<string, LiveFile>,
): Promise<HistoricalPartitionLayout | undefined> {
  const { records } = positionDeleteRecordReader(
    io,
    file,
    table,
    {
      encryption: options.encryption,
      orc: options.orc,
      signal: options.signal,
      validateImport: true,
    },
  );
  let firstPath: string | undefined;
  let previousPath: string | undefined;
  let previousPosition = -1n;
  let targetCount = 0n;
  let deleteCount = 0n;
  let layout: HistoricalPartitionLayout | undefined;
  for await (const { path, position: pos } of records) {
    if (path !== previousPath) {
      if (
        previousPath !== undefined &&
        compareValues('string', previousPath, path) > 0
      ) {
        invalidPositionOrder(file.path);
      }
      const item = data.get(path);
      if (
        !item ||
        (file.referencedDataFile && file.referencedDataFile !== path)
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Invalid position delete target: ${path}`,
        );
      }
      if (firstPath === undefined) {
        firstPath = path;
        layout = item.historicalLayout;
        file.partition = importedDeletePartition(
          table, spec, file.partition, options, layout,
        );
      }
      validatePositionDeletePartition(item, { file, specId: spec['spec-id'] });
      if (deleteSequence !== undefined && deleteSequence < item.sequence) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Position delete sequence ${deleteSequence} predates data file ` +
            `${path} (sequence ${item.sequence})`,
        );
      }
      targetCount = item.file.recordCount;
      previousPath = path;
      previousPosition = -1n;
    }
    if (pos < previousPosition) {
      invalidPositionOrder(file.path);
    }
    if (pos >= targetCount) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Delete position out of range: ${pos}`,
      );
    }
    previousPosition = pos;
    deleteCount++;
  }
  validateDeleteRecordCount(file, deleteCount);
  if (firstPath === undefined) {
    file.partition = importedDeletePartition(
      table, spec, file.partition, options,
    );
  }
  file.referencedDataFile =
    firstPath === previousPath ? (firstPath ?? null) : null;
  return layout;
}

function invalidPositionOrder(path: string): never {
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `Position deletes must be ordered by path and position: ${path}`,
  );
}
