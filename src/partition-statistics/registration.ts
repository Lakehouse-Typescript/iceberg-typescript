import { IcebergError } from '../errors.js';
import { asLong, selectSnapshot, string } from '../metadata/index.js';
import type {
  LongLike,
  PartitionStatisticsFile,
  TableMetadata,
} from '../metadata/index.js';
import {
  hasLocationScheme,
  legacyAbsoluteMetadataPath,
  resolveMetadataPath,
} from '../metadata/location.js';

export interface PartitionStatisticsFileInput {
  'snapshot-id': LongLike;
  'statistics-path': string;
  'file-size-in-bytes': LongLike;
}

export function partitionStatisticsDescriptor(
  table: TableMetadata,
  input: PartitionStatisticsFileInput,
): PartitionStatisticsFile {
  const id = asLong(input['snapshot-id'], 'partition statistics snapshot ID');
  const size = asLong(
    input['file-size-in-bytes'],
    'partition statistics file size',
  );
  const supplied = string(
    input['statistics-path'],
    'partition statistics path',
  );
  if (!supplied || size < 0n) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid partition statistics file for snapshot ${id}`,
    );
  }
  const normalized = legacyAbsoluteMetadataPath(supplied);
  const path =
    table['format-version'] === 4
      ? resolveMetadataPath(table.location, normalized)
      : normalized;
  if (!hasLocationScheme(path)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Partition statistics require an absolute path before Iceberg v4',
    );
  }
  selectSnapshot(table, { snapshotId: id });
  return {
    'snapshot-id': id,
    'statistics-path': path,
    'file-size-in-bytes': size,
  };
}

export function setPartitionStatisticsDescriptor(
  table: TableMetadata,
  file: PartitionStatisticsFile,
): void {
  table['partition-statistics'] = [
    ...(table['partition-statistics'] ?? []).filter(
      (other) => other['snapshot-id'] !== file['snapshot-id'],
    ),
    file,
  ];
}
