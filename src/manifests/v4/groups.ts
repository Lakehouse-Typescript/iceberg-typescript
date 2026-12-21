import { ManifestContent, TrackedContent } from '../wire.js';
import { IcebergError } from '../../errors.js';
import { EntryStatus } from '../index.js';
import type { ManifestReadDescriptor, NormalizedManifestEntry }
  from '../index.js';
import { asLong } from '../../metadata/index.js';
import type { Field, PartitionSpec, Primitive, TableMetadata }
  from '../../metadata/index.js';
import { resolveMetadataPath } from '../../metadata/location.js';
import { decodeMumblingBitmap } from '../../deletes/mumbling-bitmap.js';
import { v4DataEntry, v4DataSpec } from './data-files.js';
import type { V4TrackedFile } from './codec.js';

export function entryCounts(entries: readonly NormalizedManifestEntry[]) {
  const result = {
    addedFilesCount: 0,
    existingFilesCount: 0,
    deletedFilesCount: 0,
    addedRowsCount: 0n,
    existingRowsCount: 0n,
    deletedRowsCount: 0n,
  };
  for (const entry of entries) {
    const { recordCount } = entry.file;
    if (entry.status === EntryStatus.Added) {
      result.addedFilesCount++;
      result.addedRowsCount += recordCount;
    } else if (entry.status === EntryStatus.Existing) {
      result.existingFilesCount++;
      result.existingRowsCount += recordCount;
    } else {
      result.deletedFilesCount++;
      result.deletedRowsCount += recordCount;
    }
  }
  return result;
}

function manifestPositionChanges(
  parent: V4TrackedFile | undefined,
  fileCount: number,
) {
  const mask = parent?.manifestInfo?.dv;
  const positions = mask && decodeMumblingBitmap(mask);
  const { deletedPositions, replacedPositions, modifiedSnapshotId } =
    parent?.tracking ?? {};
  const deleted = deletedPositions && decodeMumblingBitmap(deletedPositions);
  const replaced = replacedPositions && decodeMumblingBitmap(replacedPositions);
  if (positions && positions.lastPosition >= fileCount) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Manifest deletion vector exceeds leaf entry count',
    );
  }
  return {
    mask, positions, deleted, replaced, deletedPositions, replacedPositions,
    modifiedSnapshotId,
  };
}

function groupDataEntries(
  table: TableMetadata,
  files: readonly V4TrackedFile[],
  path: string,
  schemaId: number,
  parent: V4TrackedFile | undefined,
) {
  const groups = new Map<
    number,
    { spec: PartitionSpec; entries: NormalizedManifestEntry[] }
  >();
  let nextRowId = parent?.tracking.firstRowId;
  const {
    mask, positions, deleted, replaced, deletedPositions, replacedPositions,
    modifiedSnapshotId,
  } = manifestPositionChanges(parent, files.length);
  for (const [index, file] of files.entries()) {
    if (file.contentType !== TrackedContent.Data) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected nested manifest ${file.location}`,
      );
    }
    const firstRowId = file.tracking.firstRowId ?? nextRowId;
    if (file.tracking.firstRowId === undefined && nextRowId !== undefined) {
      nextRowId = asLong(nextRowId + file.recordCount, 'next inherited row ID');
    }
    const spec = v4DataSpec(table, file, parent?.specId);
    if (parent?.specId !== undefined && spec['spec-id'] !== parent.specId) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Manifest partition spec does not match its root entry: ${path}`,
      );
    }
    const group = groups.get(spec['spec-id']) ?? { spec, entries: [] };
    const position = BigInt(index);
    if (!positions?.has(position)) {
      group.entries.push(
        v4DataEntry(table, file, spec, parent, firstRowId, schemaId),
      );
    } else if (deleted?.has(position) || replaced?.has(position)) {
      if (modifiedSnapshotId === undefined) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Missing snapshot ID for manifest position changes in ${path}`,
        );
      }
      const entry = v4DataEntry(
        table, file, spec, parent, firstRowId, schemaId,
      );
      group.entries.push({
        ...entry,
        status: EntryStatus.Deleted,
        snapshotId: modifiedSnapshotId,
      });
    }
    groups.set(spec['spec-id'], group);
  }
  return {
    groups, mask, deletedPositions, replacedPositions, modifiedSnapshotId,
  };
}

export function dataManifests(
  table: TableMetadata,
  files: readonly V4TrackedFile[],
  fields: readonly Field[],
  path: string,
  length: bigint,
  schemaId: number,
  snapshotId: bigint,
  sequence: bigint,
  parent?: V4TrackedFile,
): ManifestReadDescriptor[] {
  const {
    groups, mask, deletedPositions, replacedPositions, modifiedSnapshotId,
  } = groupDataEntries(table, files, path, schemaId, parent);
  const physicalTypes = new Map(fields.map((field) => [field.id, field.type]));
  return [...groups].map(([specId, { spec, entries }]) => {
    const types = new Map<string, Primitive>();
    for (const field of spec.fields) {
      const type = physicalTypes.get(field['field-id']);
      if (typeof type === 'string') {
        types.set(field.name, type);
      }
    }
    const descriptor: ManifestReadDescriptor = {
      path,
      length,
      partitionSpecId: specId,
      content: ManifestContent.Data,
      sequenceNumber: sequence,
      snapshotId,
      schemaId,
      minSequenceNumber: entries.reduce(
        (min, entry) =>
          entry.status !== EntryStatus.Deleted &&
          entry.dataSequenceNumber !== null &&
          entry.dataSequenceNumber < min
            ? entry.dataSequenceNumber
            : min,
        sequence,
      ),
      partitions: null,
      keyMetadata: parent?.keyMetadata ?? null,
      firstRowId: parent?.tracking.firstRowId ?? null,
      sourceKey: JSON.stringify([
        path,
        specId,
        mask ? Buffer.from(mask).toString('base64') : null,
        parent?.columnFiles?.map((column) => [
          column.location,
          column.fieldIds,
          column.fileSize.toString(),
          column.fileFormat,
          column.keyMetadata &&
            Buffer.from(column.keyMetadata).toString('base64'),
        ]),
        (deletedPositions || replacedPositions) && [
          modifiedSnapshotId?.toString(),
          deletedPositions && Buffer.from(deletedPositions).toString('base64'),
          replacedPositions &&
            Buffer.from(replacedPositions).toString('base64'),
        ],
      ]),
      ...((mask || deletedPositions || replacedPositions) && {
        hasPositionChanges: true,
      }),
      ...(parent?.columnFiles?.length && {
        columnFilePaths: parent.columnFiles.map((column) =>
          resolveMetadataPath(table.location, column.location),
        ),
      }),
      decoded: { entries, ...(types.size && { historicalLayout: { types } }) },
      ...entryCounts(entries),
    };
    return descriptor;
  });
}
