import { type TrackedContent, type TrackingStatus } from '../wire.js';
import type { DataFormat } from '../../io/files/formats.js';
import type {
  ColocatedDeletionVector,
  ContentFileDescriptor,
} from '../index.js';
import type { Field, IcebergType } from '../../metadata/index.js';

export interface V4Tracking {
  status: TrackingStatus;
  snapshotId?: bigint | undefined;
  dataSequenceNumber?: bigint | undefined;
  fileSequenceNumber?: bigint | undefined;
  firstRowId?: bigint | undefined;
  modifiedSnapshotId?: bigint | undefined;
  snapshotTimestamp?: bigint | undefined;
  deletedPositions?: Uint8Array | undefined;
  replacedPositions?: Uint8Array | undefined;
}

export interface V4DeletionVector
  extends Omit<ColocatedDeletionVector, 'keyMetadata'> {
  keyMetadata?: Uint8Array | undefined;
}

export interface V4ManifestInfo<Version extends 0 | 4 = 0 | 4> {
  formatVersion: Version;
  dv?: Uint8Array | undefined;
  addedFilesCount: number;
  existingFilesCount: number;
  modifiedFilesCount: number;
  deletedFilesCount: number;
  replacedFilesCount: number;
  addedRowsCount: bigint;
  existingRowsCount: bigint;
  modifiedRowsCount: bigint;
  deletedRowsCount: bigint;
  replacedRowsCount: bigint;
  minSequenceNumber: bigint;
}

export interface V4ColumnFile {
  location: string;
  fieldIds: readonly number[];
  fileFormat: DataFormat;
  fileSize: bigint;
  keyMetadata?: Uint8Array | undefined;
}

export interface V4FieldStats {
  lowerBound?: unknown;
  upperBound?: unknown;
  boundType?: IcebergType | undefined;
  valueCount?: bigint | undefined;
  nullCount?: bigint | undefined;
  nanCount?: bigint | undefined;
  totalBytes?: bigint | undefined;
}

/**
 * Locations are the original wire values, resolved against the table by the
 * caller.
 */
export interface V4TrackedFileInput {
  contentType: TrackedContent;
  tracking: V4Tracking;
  location: string;
  fileFormat: DataFormat;
  fileSize: bigint;
  recordCount: bigint;
  keyMetadata?: Uint8Array | undefined;
  splitOffsets?: readonly bigint[] | undefined;
  specId?: number | undefined;
  partition?: ReadonlyMap<number, unknown> | undefined;
  sortOrderId?: number | undefined;
  contentStats?: ReadonlyMap<number, V4FieldStats> | undefined;
  tightStats?: boolean | undefined;
  manifestInfo?: V4ManifestInfo | undefined;
  deletionVector?: V4DeletionVector | undefined;
  columnFiles?: readonly V4ColumnFile[] | undefined;
}

export type V4TrackedDataFile = V4TrackedFileInput & {
  contentType: TrackedContent.Data;
  manifestInfo?: undefined;
};

type V4TrackedManifest = V4TrackedFileInput & {
  deletionVector?: undefined;
};

export type V4NativeLeafManifest = V4TrackedManifest & {
  contentType: TrackedContent.DataManifest;
  fileFormat: 'PARQUET';
  manifestInfo: V4ManifestInfo<4>;
};

export type V4InheritedManifest = V4TrackedManifest & {
  contentType: TrackedContent.DataManifest | TrackedContent.DeleteManifest;
  fileFormat: 'AVRO';
  manifestInfo: V4ManifestInfo<0>;
};

export type V4TrackedManifestFile =
  | V4NativeLeafManifest
  | V4InheritedManifest;

export type V4TrackedFile = V4TrackedDataFile | V4TrackedManifestFile;

export interface V4Manifest {
  schemaId: number;
  partitionFields: Field[];
  contentStatsLayout?: ReadonlyMap<number, Field> | undefined;
  files: V4TrackedFile[];
}

export interface V4ManifestWriteOptions {
  schemaId: number;
  partitionFields?: readonly Field[] | undefined;
  contentStatsFields?: readonly Field[] | undefined;
  contentStatsLayout?: ReadonlyMap<number, Field> | undefined;
  properties?: Readonly<Record<string, string>> | undefined;
}

export const v4VectorDataLocations =
  new WeakMap<ContentFileDescriptor, string>();
