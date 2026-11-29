import type { SnapshotSelection } from '../metadata/index.js';
import type { EncryptionOptions } from '../encryption/index.js';
import type { OrcKeyOptions } from '../orc/read/encryption.js';
import type {
  ContentFileDescriptor,
  EntryStatus,
  ManifestFile,
  PartitionSummary,
} from '../manifests/index.js';
import type { decodeSingleValue } from '../metrics/index.js';
import type { PartitionStatistics } from '../partition-statistics/index.js';

export interface MetadataScanOptions extends SnapshotSelection {
  encryption?: EncryptionOptions;
  orc?: OrcKeyOptions;
  signal?: AbortSignal;
}

export interface MetadataSnapshotRow {
  committed_at: bigint;
  snapshot_id: bigint;
  parent_id: bigint | null;
  operation: string | null;
  manifest_list: string | null;
  root_manifest?: string;
  summary: Record<string, string> | null;
}

export interface MetadataHistoryRow {
  made_current_at: bigint;
  snapshot_id: bigint;
  parent_id: bigint | null;
  is_current_ancestor: boolean;
}

export interface MetadataRefRow {
  name: string;
  type: 'BRANCH' | 'TAG';
  snapshot_id: bigint;
  max_reference_age_in_ms: bigint | null;
  min_snapshots_to_keep: number | null;
  max_snapshot_age_in_ms: bigint | null;
}

export interface MetadataLogRow {
  timestamp: bigint;
  file: string;
  latest_snapshot_id: bigint | null;
  latest_schema_id: number | null;
  latest_sequence_number: bigint | null;
}

export interface MetadataManifestRow {
  content: ManifestFile['content'];
  path: string;
  length: bigint;
  partition_spec_id: number;
  added_snapshot_id: bigint;
  added_data_files_count: number | null;
  existing_data_files_count: number | null;
  deleted_data_files_count: number | null;
  added_delete_files_count: number | null;
  existing_delete_files_count: number | null;
  deleted_delete_files_count: number | null;
  partition_summaries: MetadataPartitionSummary[] | null;
}

interface MetadataPartitionSummary {
  contains_null: boolean;
  contains_nan: boolean | null;
  lower_bound: PartitionSummary['lowerBound'];
  upper_bound: PartitionSummary['upperBound'];
}

interface MetadataFileIdentity {
  content: ContentFileDescriptor['content'];
  file_path: string;
  file_format: ContentFileDescriptor['format'];
  spec_id: number;
  partition: ContentFileDescriptor['partition'];
  record_count: bigint;
  file_size_in_bytes: bigint;
}

interface MetadataFileMetrics {
  column_sizes: NonNullable<ContentFileDescriptor['columnSizes']> | null;
  value_counts: NonNullable<ContentFileDescriptor['valueCounts']> | null;
  null_value_counts: NonNullable<ContentFileDescriptor['nullCounts']> | null;
  nan_value_counts: NonNullable<ContentFileDescriptor['nanCounts']> | null;
  lower_bounds: NonNullable<ContentFileDescriptor['lowerBounds']> | null;
  upper_bounds: NonNullable<ContentFileDescriptor['upperBounds']> | null;
  readable_metrics: MetadataReadableMetrics;
}

interface MetadataFileLayout {
  split_offsets: bigint[] | null;
  equality_ids: number[] | null;
  sort_order_id: number | null;
  first_row_id: bigint | null;
  referenced_data_file: string | null;
  content_offset: bigint | null;
  content_size_in_bytes: bigint | null;
}

export interface MetadataFileRow
  extends MetadataFileIdentity, MetadataFileMetrics, MetadataFileLayout {}

export type MetricBound = ReturnType<typeof decodeSingleValue> | null;

export interface MetadataReadableColumnMetrics {
  column_size: bigint | null;
  value_count: bigint | null;
  null_value_count: bigint | null;
  nan_value_count: bigint | null;
  lower_bound: MetricBound;
  upper_bound: MetricBound;
}

/**
 * Metrics keyed by qualified column name. Path components containing dots or
 * quotes are quoted.
 */
export type MetadataReadableMetrics = Record<
  string,
  MetadataReadableColumnMetrics
>;

export interface MetadataEntryRow {
  status: EntryStatus;
  snapshot_id: bigint | null;
  sequence_number: bigint | null;
  file_sequence_number: bigint | null;
  data_file: Omit<MetadataFileRow, 'readable_metrics'>;
  readable_metrics: MetadataReadableMetrics;
}

export interface MetadataPositionDeleteRow {
  file_path: string;
  pos: bigint;
  delete_file_path: string;
  partition: ContentFileDescriptor['partition'];
  spec_id: number;
  content_offset: bigint | null;
  content_size_in_bytes: bigint | null;
}

export interface MetadataPartitionRow extends Omit<
  PartitionStatistics,
  'data_record_count' | 'data_file_count'
> {
  record_count: bigint;
  file_count: number;
}

export interface MetadataTableRows {
  snapshots: MetadataSnapshotRow;
  history: MetadataHistoryRow;
  refs: MetadataRefRow;
  metadata_log_entries: MetadataLogRow;
  manifests: MetadataManifestRow;
  all_manifests: MetadataManifestRow & { reference_snapshot_id: bigint };
  entries: MetadataEntryRow;
  all_entries: MetadataEntryRow;
  files: MetadataFileRow;
  data_files: MetadataFileRow;
  delete_files: MetadataFileRow;
  all_files: MetadataFileRow;
  all_data_files: MetadataFileRow;
  all_delete_files: MetadataFileRow;
  partitions: MetadataPartitionRow;
  position_deletes: MetadataPositionDeleteRow;
}

export type MetadataTableType = keyof MetadataTableRows;
export type MetadataRow = MetadataTableRows[MetadataTableType];
