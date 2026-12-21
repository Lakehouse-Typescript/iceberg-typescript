import { IcebergError } from '../../errors.js';
import type {
  ContentFile, ContentFileDescriptor, ManifestEntry, NormalizedManifestEntry,
} from '../../manifests/model.js';
import type { FileScanTask, PlannedFile, ScanTaskContext }
  from './plan-types.js';

function plannedSequenceNumber(entry: ManifestEntry): bigint {
  if (entry.dataSequenceNumber === null) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Missing data sequence number for ${entry.file.path}`,
    );
  }
  return entry.dataSequenceNumber;
}

export function toPlannedFile<File extends ContentFileDescriptor>(
  entry: ManifestEntry<File>,
  specId: number,
): PlannedFile<File> {
  return {
    file: entry.file,
    specId,
    snapshotId: entry.snapshotId,
    dataSequenceNumber: plannedSequenceNumber(entry),
    fileSequenceNumber: entry.fileSequenceNumber,
    ...(entry.snapshotTimestamp != null && {
      snapshotTimestamp: entry.snapshotTimestamp,
    }),
  };
}

export function toBoundScanTask(
  entry: NormalizedManifestEntry, specId: number, scanContext: ScanTaskContext,
): FileScanTask & PlannedFile<ContentFile> {
  return {
    file: entry.file,
    specId,
    snapshotId: entry.snapshotId,
    dataSequenceNumber: plannedSequenceNumber(entry),
    fileSequenceNumber: entry.fileSequenceNumber,
    ...(entry.snapshotTimestamp != null && {
      snapshotTimestamp: entry.snapshotTimestamp,
    }),
    deletes: [],
    scanContext,
  };
}
