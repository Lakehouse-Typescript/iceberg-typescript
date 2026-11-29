export enum FileContent {
  Data = 0,
  PositionDeletes = 1,
  EqualityDeletes = 2,
}

export enum EntryStatus {
  Existing = 0,
  Added = 1,
  Deleted = 2,
}

export enum ManifestContent {
  Data = 0,
  Deletes = 1,
}

export function isFileContent(content: unknown): content is FileContent {
  return content === FileContent.Data ||
    content === FileContent.PositionDeletes ||
    content === FileContent.EqualityDeletes;
}

export function isManifestContent(
  content: unknown,
): content is ManifestContent {
  return (
    content === ManifestContent.Data || content === ManifestContent.Deletes
  );
}

export function manifestContentForFile(content: FileContent): ManifestContent {
  return content === FileContent.Data
    ? ManifestContent.Data
    : ManifestContent.Deletes;
}

export const trackingStatus = Object.freeze({
  Existing: EntryStatus.Existing,
  Added: EntryStatus.Added,
  Deleted: EntryStatus.Deleted,
  Replaced: 3,
  Modified: 4,
});
export type TrackingStatus =
  (typeof trackingStatus)[keyof typeof trackingStatus];

export enum TrackedContent {
  Data = 0,
  DataManifest = 3,
  DeleteManifest = 4,
}

export function isEntryStatus(status: unknown): status is EntryStatus {
  return (
    status === EntryStatus.Existing ||
    status === EntryStatus.Added ||
    status === EntryStatus.Deleted
  );
}

export function isTrackingStatus(status: unknown): status is TrackingStatus {
  return (
    isEntryStatus(status) ||
    status === trackingStatus.Replaced ||
    status === trackingStatus.Modified
  );
}

export function isLiveTrackingStatus(status: TrackingStatus): boolean {
  return (
    status === trackingStatus.Existing ||
    status === trackingStatus.Added ||
    status === trackingStatus.Modified
  );
}

export const manifestField = Object.freeze({
  status: 0,
  snapshotId: 1,
  dataFile: 2,
  sequenceNumber: 3,
  fileSequenceNumber: 4,
  filePath: 100,
  fileFormat: 101,
  partition: 102,
  recordCount: 103,
  fileSize: 104,
  keyMetadata: 131,
  splitOffsets: 132,
  splitOffset: 133,
  content: 134,
  equalityIds: 135,
  equalityId: 136,
  sortOrderId: 140,
  firstRowId: 142,
  referencedDataFile: 143,
  contentOffset: 144,
  contentSize: 145,
});

type CountMetric = 'columnSizes' | 'valueCounts' | 'nullCounts' | 'nanCounts';
type BoundMetric = 'lowerBounds' | 'upperBounds';
export type MetricField =
  | [
      CountMetric,
      name: string,
      id: number,
      keyId: number,
      valueId: number,
      kind: 'long',
    ]
  | [
      BoundMetric,
      name: string,
      id: number,
      keyId: number,
      valueId: number,
      kind: 'bytes',
    ];

export const manifestMetricFields: readonly MetricField[] = [
  ['columnSizes', 'column_sizes', 108, 117, 118, 'long'],
  ['valueCounts', 'value_counts', 109, 119, 120, 'long'],
  ['nullCounts', 'null_value_counts', 110, 121, 122, 'long'],
  ['nanCounts', 'nan_value_counts', 137, 138, 139, 'long'],
  ['lowerBounds', 'lower_bounds', 125, 126, 127, 'bytes'],
  ['upperBounds', 'upper_bounds', 128, 129, 130, 'bytes'],
];

export const countMetrics = manifestMetricFields
  .filter((field) => field[5] === 'long')
  .map((field) => field[0]);

export const boundMetrics = manifestMetricFields
  .filter((field) => field[5] === 'bytes')
  .map((field) => field[0]);
