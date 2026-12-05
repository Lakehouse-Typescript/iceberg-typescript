import { isDeepStrictEqual } from 'node:util';
import type { TableMetadata } from '../../../../metadata/index.js';
import {
  tableStatisticsEntries,
} from '../../../../metadata/metrics/statistics.js';

const tableStoragePathProperties: readonly string[] = [
  'write.metadata.path',
  'write.data.path',
  'write.object-storage.path',
  'write.folder-storage.path',
];

export function sameTableOwnedPaths(
  previous: TableMetadata,
  current: TableMetadata,
): boolean {
  if (
    previous.location !== current.location ||
    previous['format-version'] !== current['format-version']
  ) {
    return false;
  }
  for (const property of tableStoragePathProperties) {
    if (previous.properties?.[property] !== current.properties?.[property]) {
      return false;
    }
  }
  return isDeepStrictEqual(previous.snapshots ?? [], current.snapshots ?? []) &&
    isDeepStrictEqual(
      tableStatisticsEntries(previous), tableStatisticsEntries(current),
    ) &&
    isDeepStrictEqual(
      previous['partition-statistics'] ?? [],
      current['partition-statistics'] ?? [],
    );
}
