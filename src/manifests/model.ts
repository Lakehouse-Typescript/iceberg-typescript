import { FileContent, type EntryStatus, type ManifestContent } from './wire.js';
import type { DataFormat, FileFormat } from '../io/files/formats.js';
import { positionDeletePathField } from '../metadata/schema/columns.js';
import { v4VectorDataLocations, type V4ColumnFile } from './v4/types.js';
import { IcebergError } from '../errors.js';
import { decodeUtf8 } from '../values/index.js';
import { legacyAbsoluteMetadataPath } from '../metadata/location.js';
import type { Schema, Primitive } from '../metadata/index.js';
import { MAX_USER_FIELD_ID } from '../metadata/schema/values.js';

export type { FileFormat } from '../io/files/formats.js';
export const POSITION_DELETE_PATH_ID = positionDeletePathField.id;
export { EntryStatus, FileContent, ManifestContent } from './wire.js';
export type Partition = Record<string, unknown>;
export interface ColocatedDeletionVector {
  location: string;
  offset: bigint;
  sizeInBytes: bigint;
  cardinality: bigint;
  keyMetadata?: Uint8Array;
}
interface ContentFileIdentity {
  path: string;
  format: FileFormat;
  content: FileContent;
  partition: Partition;
  recordCount: bigint;
  fileSize: bigint;
  sortOrderId?: number | null;
  keyMetadata?: Uint8Array | null;
  splitOffsets?: bigint[] | null;
}

interface ContentFileDetails {
  firstRowId?: bigint | null;
  referencedDataFile?: string | null;
  legacyAbsolutePaths?: true | string;
  contentOffset?: bigint | null;
  contentSize?: bigint | null;
  deletionVector?: ColocatedDeletionVector;
  columnFiles?: readonly V4ColumnFile[];
  colocated?: true;
  equalityIds?: number[] | null;
}

interface ContentFileMetrics {
  columnSizes?: Map<number, bigint> | null;
  valueCounts?: Map<number, bigint> | null;
  nullCounts?: Map<number, bigint> | null;
  nanCounts?: Map<number, bigint> | null;
  totalBytes?: Map<number, bigint> | null;
  tightStats?: boolean;
  lowerBounds?: Map<number, Uint8Array> | null;
  upperBounds?: Map<number, Uint8Array> | null;
}

export interface ContentFileDescriptor
  extends ContentFileIdentity, ContentFileDetails, ContentFileMetrics {}

export type DataFile = ContentFileDescriptor & {
  content: FileContent.Data;
  format: DataFormat;
};

export type PositionDeleteFile = ContentFileDescriptor & {
  content: FileContent.PositionDeletes;
  format: DataFormat;
};

export type EqualityDeleteFile = ContentFileDescriptor & {
  content: FileContent.EqualityDeletes;
  format: DataFormat;
  equalityIds: [number, ...number[]];
};

export type DeletionVectorFile = ContentFileDescriptor & {
  content: FileContent.PositionDeletes;
  format: 'PUFFIN';
  referencedDataFile: string;
  contentOffset: bigint;
  contentSize: bigint;
};

export type ContentFile =
  | DataFile
  | PositionDeleteFile
  | EqualityDeleteFile
  | DeletionVectorFile;

type ContentFileError =
  'CORRUPT_DATA' | 'INVALID_ARGUMENT' | 'INVALID_RESPONSE';

export function validateManifestContentFile(
  file: ContentFileDescriptor,
  version: number,
  code: ContentFileError = 'CORRUPT_DATA',
): asserts file is ContentFile {
  validateDeletionVectorMetadata(file, version);
  const { path, equalityIds, recordCount, fileSize, splitOffsets } = file;
  if (recordCount < 0n || fileSize < 0n) {
    throw new IcebergError(
      code, `Negative record count or file size in ${path}`,
    );
  }
  if (splitOffsets?.length) {
    let previous = -1n;
    for (const offset of splitOffsets) {
      if (offset <= previous) {
        throw new IcebergError(
          code, `Split offsets must be non-negative and ascending in ${path}`,
        );
      }
      previous = offset;
    }
  }
  if (file.content === FileContent.EqualityDeletes) {
    if (!equalityIds?.length) {
      throw new IcebergError(
        code, `Equality delete file ${path} is missing equality field IDs`,
      );
    }
    if (
      equalityIds.some((id) =>
        !Number.isInteger(id) || id < 1 || id > MAX_USER_FIELD_ID
      ) || new Set(equalityIds).size !== equalityIds.length
    ) {
      throw new IcebergError(code, `Invalid equality field IDs in ${path}`);
    }
  } else if (equalityIds != null) {
    throw new IcebergError(
      code, `Only equality delete files can have equality field IDs: ${path}`,
    );
  }
}

/** A v4 colocated descriptor has no total Puffin file length. */
export function colocatedDeletionFile(
  data: ContentFileDescriptor,
): DeletionVectorFile | undefined {
  const vector = data.deletionVector;
  if (!vector) {
    return;
  }
  const file: DeletionVectorFile = {
    path: vector.location,
    format: 'PUFFIN',
    content: FileContent.PositionDeletes,
    colocated: true,
    partition: data.partition,
    recordCount: vector.cardinality,
    fileSize: 0n,
    referencedDataFile: data.path,
    contentOffset: vector.offset,
    contentSize: vector.sizeInBytes,
    ...(vector.keyMetadata && { keyMetadata: vector.keyMetadata }),
  };
  const reference = v4VectorDataLocations.get(data);
  if (reference !== undefined) {
    v4VectorDataLocations.set(file, reference);
  }
  return file;
}

export function validateDeletionVectorMetadata(
  file: ContentFileDescriptor,
  version: number,
): void {
  if (file.format !== 'PUFFIN') {
    return;
  }
  if (version < 3 || file.content !== FileContent.PositionDeletes) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Puffin deletion vector ${file
        .path} requires version 3 position delete metadata`,
    );
  }
  if (!file.referencedDataFile) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Deletion vector ${file.path} is missing its referenced data file`,
    );
  }
  const { contentOffset: offset, contentSize: size } = file;
  if (
    offset == null ||
    size == null ||
    offset < 4n ||
    size <= 0n ||
    offset + size > file.fileSize
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Invalid deletion vector range in ${file.path}`,
    );
  }
}

export function referencedPositionDeletePath(
  file: ContentFileDescriptor,
  inferFromBounds = true,
): string | undefined {
  if (file.content !== FileContent.PositionDeletes) {
    return;
  }
  if (file.referencedDataFile != null) {
    return file.referencedDataFile;
  }
  if (!inferFromBounds || file.format === 'PUFFIN') {
    return;
  }
  const lower = file.lowerBounds?.get(POSITION_DELETE_PATH_ID);
  const upper = file.upperBounds?.get(POSITION_DELETE_PATH_ID);
  if (
    !lower?.length ||
    lower.length !== upper?.length ||
    !lower.every((byte, index) => byte === upper[index])
  ) {
    return;
  }
  const path = decodeUtf8(lower);
  const legacy = file.legacyAbsolutePaths;
  return legacy
    ? legacyAbsoluteMetadataPath(path, legacy === true ? undefined : legacy)
    : path;
}
/** Original snapshot of a legacy file with an unstored file sequence. */
export const legacyFileSequence = Symbol('legacy file sequence');

export interface ManifestEntry<
  File extends ContentFileDescriptor = ContentFileDescriptor,
> {
  status: EntryStatus;
  snapshotId: bigint | null;
  dataSequenceNumber: bigint | null;
  fileSequenceNumber: bigint | null;
  [legacyFileSequence]?: bigint | null;
  file: File;
  modifiedSnapshotId?: bigint;
  snapshotTimestamp?: bigint | null;
}

export type NormalizedManifestEntry = ManifestEntry<ContentFile>;

export interface HistoricalPartitionLayout {
  schema?: Schema;
  types: ReadonlyMap<string, Primitive>;
}

export function historicalPartitionLayoutKey(
  layout: HistoricalPartitionLayout | undefined,
): string {
  return layout
    ? JSON.stringify([layout.schema?.['schema-id'] ?? null, [...layout.types]])
    : '';
}

export interface LoadedManifest<
  File extends ContentFileDescriptor = ContentFile,
> {
  entries: ManifestEntry<File>[];
  historicalLayout?: HistoricalPartitionLayout;
  embeddedSchema?: Schema;
}
export interface PartitionSummary {
  containsNull: boolean;
  containsNaN: boolean | null;
  boundsOmitted?: true;
  lowerBound: Uint8Array | null;
  upperBound: Uint8Array | null;
}
interface ManifestIdentity {
  path: string;
  length: bigint;
  partitionSpecId: number;
  content: ManifestContent;
  sequenceNumber: bigint;
  minSequenceNumber: bigint;
  snapshotId: bigint;
}

interface ManifestCounts {
  addedFilesCount: number | null;
  existingFilesCount: number | null;
  deletedFilesCount: number | null;
  addedRowsCount: bigint | null;
  existingRowsCount: bigint | null;
  deletedRowsCount: bigint | null;
}

interface ManifestReadState {
  snapshotTimestamp?: bigint | null;
  partitions: PartitionSummary[] | null;
  keyMetadata: Uint8Array | null;
  firstRowId: bigint | null;
  legacyAbsolutePaths?: true | string;
  /** Physical v4 manifests can contain records for multiple partition specs. */
  sourceKey?: string;
  columnFilePaths?: readonly string[];
  schemaId?: number;
  /**
   * Java 1.12 preview v4 used Avro manifest lists before draft root manifests.
   */
  preview?: true;
}

export interface ManifestFile
  extends ManifestIdentity, ManifestCounts, ManifestReadState {}

export interface ManifestReadDescriptor extends ManifestFile {
  decoded?: LoadedManifest;
  /** A v4 leaf contains a position mask or tracked position changes. */
  hasPositionChanges?: true;
}

export function manifestKey(manifest: ManifestFile): string {
  return manifest.sourceKey ?? manifest.path;
}

export function mayHaveAddedOrExistingFiles(manifest: ManifestFile): boolean {
  return manifest.addedFilesCount !== 0 || manifest.existingFilesCount !== 0;
}

export function fileIdentity(file: ContentFileDescriptor): string {
  return JSON.stringify([file.path, file.contentOffset?.toString() ?? null]);
}
