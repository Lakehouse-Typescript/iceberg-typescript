import { isLiveTrackingStatus, trackingStatus } from '../wire.js';
import { IcebergError } from '../../errors.js';
import { EntryStatus, FileContent } from '../index.js';
import type { NormalizedManifestEntry, DataFile } from '../index.js';
import { isUnpartitioned, specsFor } from '../../metadata/index.js';
import { fieldPath } from '../../metadata/schema/fields.js';
import type { PartitionSpec, TableMetadata } from '../../metadata/index.js';
import { resolveMetadataPath } from '../../metadata/location.js';
import { isKnownTransform } from '../../values/index.js';
import { applyV4FileStatistics } from './file-statistics.js';
import { v4VectorDataLocations } from './types.js';
import type { V4TrackedFile } from './codec.js';

// Keep the wire location for retained data files whose Puffin footer refers to
// it.
export function liveTracking(file: V4TrackedFile): boolean {
  return isLiveTrackingStatus(file.tracking.status);
}

export function trackedFilePaths(file: V4TrackedFile): readonly string[] {
  return [
    file.location,
    ...(file.deletionVector ? [file.deletionVector.location] : []),
    ...(file.columnFiles?.map((column) => column.location) ?? []),
  ];
}

export function v4DataSpec(
  table: TableMetadata,
  file: V4TrackedFile,
  leafSpecId?: number,
): PartitionSpec {
  const specs = specsFor(table);
  const id = file.specId ?? leafSpecId;
  const spec =
    id === undefined
      ? (specs.find(
          (candidate) => candidate.fields.length === 0 && !file.partition?.size,
        ) ??
        specs.find(
          (candidate) =>
            candidate['spec-id'] === table['default-spec-id'] &&
            isUnpartitioned(candidate),
        ) ??
        specs.find(isUnpartitioned))
      : specs.find((candidate) => candidate['spec-id'] === id);
  if (!spec) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Missing partition spec for ${file.location}`,
    );
  }
  return spec;
}

export function v4DataFile(
  table: TableMetadata,
  file: V4TrackedFile,
  spec: PartitionSpec,
  firstRowId: bigint | undefined,
  manifestSchemaId: number | undefined,
  snapshotId: bigint | undefined,
): DataFile {
  const vector = file.deletionVector;
  if (vector && vector.cardinality > file.recordCount) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid deletion vector cardinality for ${file.location}`,
    );
  }
  const result: DataFile = {
    content: FileContent.Data,
    format: file.fileFormat,
    path: resolveMetadataPath(table.location, file.location),
    fileSize: file.fileSize,
    recordCount: file.recordCount,
    firstRowId: firstRowId ?? null,
    tightStats: file.tightStats ?? false,
    partition: Object.fromEntries(
      spec.fields.map((field) => {
        if (
          field.transform !== 'void' &&
          isKnownTransform(field.transform) &&
          !file.partition?.has(field['field-id']) &&
          !(field.transform === 'identity' &&
            field['source-id'] !== undefined &&
            unknownPartitionSource(
              table, manifestSchemaId, snapshotId,
              field['source-id'],
            ))
        ) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Missing partition field ${field['field-id']} for ${file.location}`,
          );
        }
        return [field.name, file.partition?.get(field['field-id']) ?? null];
      }),
    ),
    ...(file.keyMetadata && { keyMetadata: file.keyMetadata }),
    ...(file.sortOrderId !== undefined && { sortOrderId: file.sortOrderId }),
    ...(file.splitOffsets && { splitOffsets: [...file.splitOffsets] }),
    ...(file.columnFiles?.length && {
      columnFiles: file.columnFiles.map((column) => ({
        ...column,
        location: resolveMetadataPath(table.location, column.location),
      })),
    }),
    ...(vector && {
      deletionVector: {
        location: resolveMetadataPath(table.location, vector.location),
        offset: vector.offset,
        sizeInBytes: vector.sizeInBytes,
        cardinality: vector.cardinality,
        ...(vector.keyMetadata && { keyMetadata: vector.keyMetadata }),
      },
    }),
  };
  if (vector) {
    v4VectorDataLocations.set(result, file.location);
  }
  applyV4FileStatistics(result, file.contentStats);
  return result;
}

function unknownPartitionSource(
  table: TableMetadata,
  manifestSchemaId: number | undefined,
  snapshotId: bigint | undefined,
  sourceId: number,
): boolean {
  const sourceType = (schemaId: number | undefined) => {
    const schema = table.schemas?.find(
      (item) => item['schema-id'] === schemaId,
    );
    return schema && fieldPath(schema.fields, sourceId)?.at(-1)?.type;
  };
  if (sourceType(manifestSchemaId) === 'unknown') {
    return true;
  }
  // Rewritten manifests may use newer schemas than the data files they track.
  const added = table.snapshots?.find(
    (item) => item['snapshot-id'] === snapshotId,
  );
  return sourceType(added?.['schema-id']) === 'unknown';
}

export function v4DataEntry(
  table: TableMetadata,
  file: V4TrackedFile,
  spec: PartitionSpec,
  parent: V4TrackedFile | undefined,
  firstRowId: bigint | undefined,
  manifestSchemaId: number | undefined,
): NormalizedManifestEntry {
  const { tracking } = file;
  let status: EntryStatus;
  if (!liveTracking(file)) {
    status = EntryStatus.Deleted;
  } else if (tracking.status === trackingStatus.Added) {
    status = EntryStatus.Added;
  } else {
    status = EntryStatus.Existing;
  }
  const dataSequenceNumber =
    tracking.dataSequenceNumber ??
    (tracking.status === trackingStatus.Added ||
      (tracking.status === trackingStatus.Modified && file.columnFiles?.length)
      ? parent?.tracking.dataSequenceNumber
      : undefined);
  const fileSequenceNumber =
    tracking.fileSequenceNumber ??
    (tracking.status === trackingStatus.Added
      ? parent?.tracking.dataSequenceNumber
      : undefined);
  const snapshotId = tracking.snapshotId ?? parent?.tracking.snapshotId;
  if (
    snapshotId === undefined ||
    dataSequenceNumber === undefined ||
    fileSequenceNumber === undefined ||
    firstRowId === undefined
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Missing inherited tracking metadata for ${file.location}`,
    );
  }
  return {
    status,
    snapshotId,
    dataSequenceNumber,
    fileSequenceNumber,
    snapshotTimestamp:
      tracking.snapshotTimestamp ?? parent?.tracking.snapshotTimestamp ?? null,
    file: v4DataFile(
      table, file, spec, firstRowId, manifestSchemaId, snapshotId,
    ),
    ...(tracking.modifiedSnapshotId !== undefined && {
      modifiedSnapshotId: tracking.modifiedSnapshotId,
    }),
  };
}
