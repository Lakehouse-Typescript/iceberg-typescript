import {
  EntryStatus, isLiveTrackingStatus, ManifestContent, TrackedContent,
  trackingStatus,
} from '../../../manifests/wire.js';
import { IcebergError } from '../../../errors.js';
import { loadManifest } from '../../../manifests/index.js';
import type {
  ContentFileDescriptor,
  ManifestEntry,
  ManifestFile,
} from '../../../manifests/index.js';
import type { Field, PartitionSpec, Primitive, TableMetadata }
  from '../../../metadata/index.js';
import { schemaFor } from '../../../metadata/schema.js';
import { fieldPath } from '../../../metadata/fields.js';
import { relativizeMetadataPath, retainedMetadataPath }
  from '../../../metadata/location.js';
import type { V4SnapshotManifestOptions } from '../root-manifest.js';
import type {
  V4DeletionVector, V4FieldStats, V4ManifestInfo, V4TrackedFile, V4Tracking,
} from '../../../manifests/v4/codec.js';
import { transformType } from '../../../values/index.js';

export function manifestInfo(
  files: readonly Pick<V4TrackedFile, 'recordCount' | 'tracking'>[],
  sequence: bigint,
): V4ManifestInfo<4> {
  const info: V4ManifestInfo<4> = {
    formatVersion: 4,
    addedFilesCount: 0,
    existingFilesCount: 0,
    deletedFilesCount: 0,
    replacedFilesCount: 0,
    modifiedFilesCount: 0,
    addedRowsCount: 0n,
    existingRowsCount: 0n,
    deletedRowsCount: 0n,
    replacedRowsCount: 0n,
    modifiedRowsCount: 0n,
    minSequenceNumber: sequence,
  };
  for (const file of files) {
    const { status, dataSequenceNumber } = file.tracking;
    if (status === trackingStatus.Added) {
      info.addedFilesCount++;
      info.addedRowsCount += file.recordCount;
    } else if (status === trackingStatus.Existing) {
      info.existingFilesCount++;
      info.existingRowsCount += file.recordCount;
    } else if (status === trackingStatus.Deleted) {
      info.deletedFilesCount++;
      info.deletedRowsCount += file.recordCount;
    } else if (status === trackingStatus.Replaced) {
      info.replacedFilesCount++;
      info.replacedRowsCount += file.recordCount;
    } else {
      info.modifiedFilesCount++;
      info.modifiedRowsCount += file.recordCount;
    }
    if (
      isLiveTrackingStatus(status) &&
      dataSequenceNumber !== undefined &&
      dataSequenceNumber < info.minSequenceNumber
    ) {
      info.minSequenceNumber = dataSequenceNumber;
    }
  }
  return info;
}

export function trackedFilePaths(file: V4TrackedFile): string[] {
  return [
    file.location,
    ...(file.deletionVector ? [file.deletionVector.location] : []),
    ...(file.columnFiles?.map((column) => column.location) ?? []),
  ];
}

export function trackedLeaf(
  { table, sequence, snapshotId }: V4SnapshotManifestOptions,
  location: string,
  fileSize: bigint,
  keyMetadata: Uint8Array | null,
  files: readonly V4TrackedFile[],
  firstRowId: bigint,
  specId: number | undefined,
  bounds: ReadonlyMap<number, V4FieldStats> | undefined,
): V4TrackedFile {
  return {
    contentType: TrackedContent.DataManifest,
    tracking: {
      status: trackingStatus.Added,
      snapshotId,
      dataSequenceNumber: sequence,
      fileSequenceNumber: sequence,
      firstRowId,
    },
    location: relativizeMetadataPath(table.location, location),
    fileFormat: 'PARQUET',
    fileSize,
    recordCount: BigInt(files.length),
    keyMetadata: keyMetadata ?? undefined,
    ...(bounds !== undefined && { contentStats: bounds, tightStats: true }),
    specId,
    manifestInfo: manifestInfo(files, sequence),
  };
}

export function partitionFields(
  spec: PartitionSpec,
  types: ReadonlyMap<string, Primitive>,
): Field[] {
  return spec.fields.flatMap((field) => {
    const type = types.get(field.name);
    return type === undefined || type === 'unknown'
      ? []
      : [{ id: field['field-id'], name: field.name, type, required: false }];
  });
}

export function partitionFieldsForWrite(
  table: TableMetadata,
  spec: PartitionSpec,
  fields: readonly Field[],
): readonly Field[] {
  if (fields.length === spec.fields.length) {
    return fields;
  }
  const schema = schemaFor(table);
  const stored = new Set(fields.map(({ id }) => id));
  const missing: Field[] = [];
  for (const field of spec.fields) {
    const id = field['field-id'];
    const sourceId = field['source-id'];
    if (field.transform !== 'identity' || sourceId === undefined ||
      stored.has(id)) {
      continue;
    }
    const source = fieldPath(schema.fields, sourceId)?.at(-1);
    if (!source || source.type === 'unknown') {
      continue;
    }
    try {
      // A previously unknown identity result becomes a typed null on rewrite.
      const type = transformType(field.transform, source.type);
      missing.push({ id, name: field.name, type, required: false });
    } catch (error) {
      if (!(error instanceof IcebergError) ||
        error.icebergCode !== 'UNSUPPORTED_FEATURE') {
        throw error;
      }
    }
  }
  return missing.length ? [...fields, ...missing] : fields;
}

export function dataTracking(entry: ManifestEntry): V4Tracking {
  return {
    status: entry.status,
    snapshotId: entry.snapshotId ?? undefined,
    dataSequenceNumber: entry.dataSequenceNumber ?? undefined,
    fileSequenceNumber: entry.fileSequenceNumber ?? undefined,
    firstRowId: entry.file.firstRowId ?? undefined,
    modifiedSnapshotId: entry.modifiedSnapshotId,
  };
}

export function retainedTracking(tracking: V4Tracking): V4Tracking {
  const {
    deletedPositions: _deletedPositions,
    replacedPositions: _replacedPositions,
    ...assigned
  } = tracking;
  return { ...assigned, status: trackingStatus.Existing };
}

export function trackedVector(
  file: ContentFileDescriptor,
  table: TableMetadata,
): V4DeletionVector {
  const {
    path,
    contentOffset: offset,
    contentSize: sizeInBytes,
    recordCount: cardinality,
  } = file;
  if (file.format !== 'PUFFIN' || offset == null || sizeInBytes == null) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Invalid v4 deletion vector ${path}`,
    );
  }
  return {
    location: relativizeMetadataPath(table.location, path),
    offset,
    sizeInBytes,
    cardinality,
    keyMetadata: file.keyMetadata ?? undefined,
  };
}

function legacyManifestInfo(manifest: ManifestFile): V4ManifestInfo<0> {
  return {
    formatVersion: 0,
    addedFilesCount: manifest.addedFilesCount ?? 0,
    existingFilesCount: manifest.existingFilesCount ?? 0,
    deletedFilesCount: manifest.deletedFilesCount ?? 0,
    replacedFilesCount: 0,
    modifiedFilesCount: 0,
    addedRowsCount: manifest.addedRowsCount ?? 0n,
    existingRowsCount: manifest.existingRowsCount ?? 0n,
    deletedRowsCount: manifest.deletedRowsCount ?? 0n,
    replacedRowsCount: 0n,
    modifiedRowsCount: 0n,
    minSequenceNumber: manifest.minSequenceNumber,
  };
}

const legacyCounts = [
  'addedFilesCount', 'existingFilesCount', 'deletedFilesCount',
  'addedRowsCount', 'existingRowsCount', 'deletedRowsCount',
] satisfies readonly (keyof V4ManifestInfo<0> & keyof ManifestFile)[];

export async function legacyTrackedManifest(
  { io, table }: V4SnapshotManifestOptions,
  manifest: ManifestFile,
  importing: boolean,
  spec: (id: number) => PartitionSpec,
  allocate: (rows: bigint) => bigint,
  verifyRowCount?: (file: ContentFileDescriptor) => Promise<void>,
): Promise<V4TrackedFile> {
  if (manifest.preview) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Writing Java preview v4 tables is unavailable',
    );
  }
  const allowInheritance =
    manifest.content === ManifestContent.Data && manifest.firstRowId === null;
  let info = legacyManifestInfo(manifest);
  if (
    !importing &&
    (allowInheritance || legacyCounts.some((key) => manifest[key] === null))
  ) {
    const { entries } = await loadManifest(
      io,
      manifest,
      spec(manifest.partitionSpecId),
      table,
    );
    if (allowInheritance && verifyRowCount) {
      for (const { file, status } of entries) {
        if (status !== EntryStatus.Deleted && file.firstRowId == null) {
          await verifyRowCount(file);
        }
      }
    }
    info = {
      ...manifestInfo(
        entries.map((entry) => ({
          recordCount: entry.file.recordCount,
          tracking: dataTracking(entry),
        })),
        manifest.minSequenceNumber,
      ),
      formatVersion: 0,
    };
    if (
      allowInheritance &&
      legacyCounts.some(
        (key) => manifest[key] !== null && manifest[key] !== info[key],
      )
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Invalid legacy row counts in ${manifest.path}`,
      );
    }
  }
  const firstRowId =
    manifest.firstRowId ??
    (allowInheritance
      ? allocate(info.addedRowsCount + info.existingRowsCount)
      : undefined);
  return {
    contentType: manifest.content === ManifestContent.Data
      ? TrackedContent.DataManifest : TrackedContent.DeleteManifest,
    fileFormat: 'AVRO',
    location: retainedMetadataPath(table.location, manifest.path),
    tracking: {
      status: importing ? 1 : 0,
      snapshotId: manifest.snapshotId,
      firstRowId,
      dataSequenceNumber: manifest.sequenceNumber,
      fileSequenceNumber: manifest.sequenceNumber,
    },
    fileSize: manifest.length,
    recordCount: BigInt(
      info.addedFilesCount + info.existingFilesCount + info.deletedFilesCount,
    ),
    specId: manifest.partitionSpecId,
    keyMetadata: manifest.keyMetadata ?? undefined,
    manifestInfo: info,
  };
}
