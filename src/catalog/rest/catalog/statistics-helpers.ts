import { mainBranch } from '../../../metadata/schema/values.js';
import {
  isStatisticsPath, statisticsSnapshotId, tableStatisticsEntries,
} from '../../../metadata/metrics/statistics.js';
import type {
  PartitionStatisticsFile, TableMetadata,
} from '../../../metadata/index.js';
import type { StagedStatistics } from '../../../metrics/table-statistics.js';
import type { RestTableResponse } from '../types.js';

export function statisticsEntries(
  metadata: TableMetadata,
  field: 'statistics' | 'partition-statistics',
): readonly unknown[] {
  return field === 'statistics'
    ? tableStatisticsEntries(metadata)
    : metadata[field] ?? [];
}

export function statisticsConfirmation<T extends PartitionStatisticsFile>(
  uuid: string,
  field: 'statistics' | 'partition-statistics',
  { file, keys = [], wrappingKey }: StagedStatistics<T>,
) {
  const encryptionKeys =
    wrappingKey &&
    !keys.some((key) => key['key-id'] === wrappingKey['key-id'])
      ? [...keys, wrappingKey]
      : keys;
  const referencesStagedFiles = (result: RestTableResponse): boolean =>
    result.metadata['table-uuid'] === uuid &&
    statisticsEntries(result.metadata, field).some(
      (candidate) => isStatisticsPath(candidate) &&
        candidate['statistics-path'] === file['statistics-path'],
    );
  const matches = (result: RestTableResponse): boolean =>
    result.metadata['table-uuid'] === uuid &&
    !!result.metadata.snapshots?.some(
      (snapshot) => snapshot['snapshot-id'] === file['snapshot-id'],
    ) &&
    statisticsEntries(result.metadata, field).some(
      (candidate) =>
        isStatisticsPath(candidate) &&
        statisticsSnapshotId(candidate) === file['snapshot-id'] &&
        candidate['statistics-path'] === file['statistics-path'] &&
        candidate['file-size-in-bytes'] === file['file-size-in-bytes'] &&
        (!('key-metadata' in file) ||
          ('key-metadata' in candidate &&
            candidate['key-metadata'] === file['key-metadata'])),
    ) &&
    encryptionKeys.every((key) =>
      result.metadata['encryption-keys']?.some(
        (candidate) =>
          candidate['key-id'] === key['key-id'] &&
          candidate['encrypted-key-metadata'] ===
            key['encrypted-key-metadata'],
      ),
    );
  return { matches, referencesStagedFiles };
}

export function statisticsReference(
  metadata: TableMetadata,
  target: PartitionStatisticsFile['snapshot-id'],
  attempt: number,
  selectedRef: string | undefined,
  pinSnapshot: boolean,
): string | undefined {
  if (!pinSnapshot) {
    return attempt === 0 ? selectedRef : undefined;
  }
  // Older retained snapshots may have no ref.
  return metadata['current-snapshot-id'] === target
    ? mainBranch
    : Object.entries(metadata.refs ?? {}).find(
        ([, value]) => value['snapshot-id'] === target,
      )?.[0];
}
