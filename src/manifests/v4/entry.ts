import { INT_MAX } from '../../metadata/schema/values.js';
import { decodeMumblingBitmap } from '../../deletes/mumbling-bitmap.js';
import { nonnegative } from '../field-validation.js';
import { isTrackingStatus, TrackedContent, trackingStatus } from '../wire.js';
import { isDataFormat } from '../../io/files/formats.js';
import { rowIdField } from '../../metadata/schema/columns.js';
import { IcebergError } from '../../errors.js';
import { array, asLong, integer, object, string }
  from '../../metadata/index.js';
import type { Field } from '../../metadata/index.js';
import { binary } from '../../values/index.js';
import { readV4ContentStats } from './stats-schema.js';
import { validateMetadataPath } from '../../metadata/location.js';
import type { StatsLayout } from './stats-schema.js';
import type {
  V4ColumnFile,
  V4DeletionVector,
  V4ManifestInfo,
  V4TrackedFile,
  V4TrackedFileInput,
  V4Tracking,
} from './types.js';

export function manifestCount(value: unknown, label: string): number {
  const n = integer(value, label);
  if (n < 0 || n > INT_MAX) {
    throw new IcebergError('CORRUPT_DATA', `Invalid ${label}`);
  }
  return n;
}

function optional<T>(
  value: unknown,
  read: (value: unknown) => T,
): T | undefined {
  return value == null ? undefined : read(value);
}

function path(value: unknown): string {
  const location = string(value, 'v4 file location');
  if (location.length === 0) {
    throw new IcebergError('CORRUPT_DATA', 'Empty v4 file location');
  }
  return location;
}

function fileFormat(value: unknown): V4TrackedFile['fileFormat'] {
  const format = string(value, 'v4 file format').toUpperCase();
  if (!isDataFormat(format)) {
    throw new IcebergError('CORRUPT_DATA', `Invalid v4 file format ${format}`);
  }
  return format;
}

export function validateSplitOffsets(
  offsets: readonly bigint[],
  code: 'INVALID_ARGUMENT' | 'CORRUPT_DATA',
): void {
  let previous = 0n;
  for (const offset of offsets) {
    if (offset < previous) {
      throw new IcebergError(code, 'Invalid or unsorted v4 split offsets');
    }
    previous = offset;
  }
}

function splitOffsets(value: unknown): bigint[] {
  const offsets = array(value, 'v4 split offsets').map((item) =>
    nonnegative(item, 'v4 split offset'),
  );
  validateSplitOffsets(offsets, 'CORRUPT_DATA');
  return offsets;
}

function readTracking(raw: unknown): V4Tracking {
  const tracking = object(raw, 'v4 tracking');
  const status = tracking.status;
  if (!isTrackingStatus(status)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid v4 tracking status');
  }
  return {
    status,
    snapshotId: optional(tracking.snapshot_id, (value) =>
      asLong(value, 'snapshot ID'),
    ),
    modifiedSnapshotId: optional(tracking.modified_snapshot_id, (value) =>
      asLong(value, 'modified snapshot ID'),
    ),
    dataSequenceNumber: optional(tracking.sequence_number, (value) =>
      nonnegative(value, 'data sequence number'),
    ),
    fileSequenceNumber: optional(tracking.file_sequence_number, (value) =>
      nonnegative(value, 'file sequence number'),
    ),
    firstRowId: optional(tracking.first_row_id, (value) =>
      nonnegative(value, 'first row ID'),
    ),
    deletedPositions: optional(tracking.deleted_positions, binary),
    replacedPositions: optional(tracking.replaced_positions, binary),
    snapshotTimestamp: optional(tracking.snapshot_timestamp, (value) =>
      asLong(value, 'snapshot timestamp'),
    ),
  };
}

function readManifestInfo(raw: unknown): V4ManifestInfo {
  const info = object(raw, 'v4 manifest info');
  const formatVersion = info.format_version;
  if (formatVersion !== 0 && formatVersion !== 4) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid v4 tracked manifest version',
    );
  }
  return {
    formatVersion,
    dv: optional(info.dv, binary),
    addedFilesCount: manifestCount(info.added_files_count, 'added files count'),
    existingFilesCount: manifestCount(
      info.existing_files_count,
      'existing files count',
    ),
    modifiedFilesCount: manifestCount(
      info.modified_files_count,
      'modified files count',
    ),
    deletedFilesCount: manifestCount(
      info.deleted_files_count,
      'deleted files count',
    ),
    replacedFilesCount: manifestCount(
      info.replaced_files_count,
      'replaced files count',
    ),
    addedRowsCount: nonnegative(info.added_rows_count, 'added rows count'),
    existingRowsCount: nonnegative(
      info.existing_rows_count,
      'existing rows count',
    ),
    modifiedRowsCount: nonnegative(
      info.modified_rows_count,
      'modified rows count',
    ),
    deletedRowsCount: nonnegative(
      info.deleted_rows_count, 'deleted rows count',
    ),
    replacedRowsCount: nonnegative(
      info.replaced_rows_count,
      'replaced rows count',
    ),
    minSequenceNumber: nonnegative(
      info.min_sequence_number,
      'minimum sequence number',
    ),
  };
}

function readDV(raw: unknown): V4DeletionVector {
  const dv = object(raw, 'v4 deletion vector');
  return {
    location: path(dv.location),
    offset: nonnegative(dv.offset, 'deletion vector offset'),
    sizeInBytes: nonnegative(dv.size_in_bytes, 'deletion vector size'),
    cardinality: nonnegative(dv.cardinality, 'deletion vector cardinality'),
    keyMetadata: optional(dv.key_metadata, binary),
  };
}

function readColumnFiles(raw: unknown): V4ColumnFile[] {
  return array(raw, 'v4 column files').map((item) => {
    const file = object(item, 'v4 column file');
    return {
      location: path(file.location),
      fileFormat: fileFormat(file.file_format),
      fileSize: nonnegative(file.file_size_in_bytes, 'column file size'),
      fieldIds: array(file.field_ids, 'column file field IDs').map((id) =>
        manifestCount(id, 'column file field ID'),
      ),
      keyMetadata: optional(file.key_metadata, binary),
    };
  });
}

function validateManifestPositions(
  count: bigint,
  maskBytes: Uint8Array | undefined,
  { deletedPositions, replacedPositions, modifiedSnapshotId }: V4Tracking,
): void {
  if (!maskBytes && !deletedPositions && !replacedPositions) {
    return;
  }
  const mask = maskBytes && decodeMumblingBitmap(maskBytes);
  const deleted = deletedPositions && decodeMumblingBitmap(deletedPositions);
  const replaced = replacedPositions && decodeMumblingBitmap(replacedPositions);
  if (!mask || ((deleted || replaced) && modifiedSnapshotId === undefined)) {
    throw new IcebergError(
      'INVALID_METADATA', 'Incomplete manifest bitmap tracking',
    );
  }
  if (mask.lastPosition >= count) {
    throw new IcebergError(
      'INVALID_METADATA', 'Manifest bitmap position exceeds record count',
    );
  }
  for (const position of deleted?.positions() ?? []) {
    if (!mask.has(position) || replaced?.has(position)) {
      throw new IcebergError(
        'INVALID_METADATA', 'Invalid deleted manifest position',
      );
    }
  }
  for (const position of replaced?.positions() ?? []) {
    if (!mask.has(position)) {
      throw new IcebergError(
        'INVALID_METADATA', 'Invalid replaced manifest position',
      );
    }
  }
}

export function validateTrackedFile(
  file: V4TrackedFileInput,
): asserts file is V4TrackedFile {
  validateMetadataPath(file.location);
  if (
    file.tracking.status === trackingStatus.Modified &&
    file.tracking.modifiedSnapshotId === undefined
  ) {
    throw new IcebergError(
      'INVALID_METADATA', 'MODIFIED v4 entries require modified_snapshot_id',
    );
  }
  const info = file.manifestInfo;
  const manifest = file.contentType !== TrackedContent.Data;
  if (manifest !== Boolean(info)) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Manifest info must be set for tracked manifests only',
    );
  }
  if (
    !manifest &&
    (file.tracking.deletedPositions !== undefined ||
      file.tracking.replacedPositions !== undefined)
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Manifest position tracking requires a tracked manifest',
    );
  }
  if (
    info?.formatVersion === 4 &&
    (file.contentType !== TrackedContent.DataManifest ||
      file.fileFormat !== 'PARQUET')
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'A v4 leaf manifest must be a Parquet data manifest',
    );
  }
  if (info?.formatVersion === 0 && file.fileFormat !== 'AVRO') {
    throw new IcebergError(
      'INVALID_METADATA',
      'A pre-v4 leaf manifest must be Avro',
    );
  }
  if (info) {
    const count =
      info.addedFilesCount + info.existingFilesCount +
      info.modifiedFilesCount + info.deletedFilesCount +
      info.replacedFilesCount;
    if (BigInt(count) !== file.recordCount) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Manifest status counts must sum to record_count',
      );
    }
    validateManifestPositions(file.recordCount, info.dv, file.tracking);
  }
  const dv = file.deletionVector;
  if (dv) {
    validateMetadataPath(dv.location);
  }
  if (
    dv &&
    (manifest ||
      dv.offset < 4n ||
      dv.sizeInBytes <= 0n ||
      dv.cardinality > file.recordCount)
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Invalid v4 tracked deletion vector',
    );
  }
  validateColumnFiles(file, manifest);
}

function validateColumnFiles(
  file: V4TrackedFileInput,
  manifest: boolean,
): void {
  if (
    file.columnFiles !== undefined &&
    manifest &&
    file.manifestInfo?.formatVersion !== 4
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Column files require a data file or v4 leaf manifest',
    );
  }
  const ids = new Set<number>();
  for (const column of file.columnFiles ?? []) {
    validateMetadataPath(column.location);
    for (const id of column.fieldIds) {
      if (
        id < 0 ||
        (id === 0 && !manifest) ||
        id === rowIdField.id ||
        ids.has(id)
      ) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Invalid or duplicate v4 column file field ID ${id}`,
        );
      }
      ids.add(id);
    }
  }
}

function readPartition(
  raw: unknown,
  fields: readonly Field[],
): ReadonlyMap<number, unknown> {
  const values = object(raw, 'v4 partition');
  return new Map(fields.map(({ id, name }) => [id, values[name]]));
}

export function readTrackedFile(
  row: Record<string, unknown>,
  partitionFields: readonly Field[],
  stats: StatsLayout,
): V4TrackedFile {
  const contentType = row.content_type;
  if (
    contentType !== TrackedContent.Data &&
    contentType !== TrackedContent.DataManifest &&
    contentType !== TrackedContent.DeleteManifest
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid v4 tracked content type');
  }
  const file: V4TrackedFileInput = {
    contentType,
    tracking: readTracking(row.tracking),
    location: path(row.location),
    fileFormat: fileFormat(row.file_format),
    recordCount: nonnegative(row.record_count, 'v4 record count'),
    fileSize: nonnegative(row.file_size_in_bytes, 'v4 file size'),
    keyMetadata: optional(row.key_metadata, binary),
    splitOffsets: optional(row.split_offsets, splitOffsets),
    specId: optional(row.spec_id, (value) =>
      manifestCount(value, 'partition spec ID'),
    ),
    partition: optional(row.partition, (value) =>
      readPartition(value, partitionFields),
    ),
    sortOrderId: optional(row.sort_order_id, (value) =>
      manifestCount(value, 'sort order ID'),
    ),
    contentStats: readV4ContentStats(row.content_stats, stats),
    tightStats:
      typeof row.tight_stats === 'boolean' ? row.tight_stats : undefined,
    manifestInfo: optional(row.manifest_info, readManifestInfo),
    deletionVector: optional(row.deletion_vector, readDV),
    columnFiles: optional(row.column_files, readColumnFiles),
  };
  validateTrackedFile(file);
  return file;
}
