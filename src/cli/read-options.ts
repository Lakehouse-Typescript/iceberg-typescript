import type { MetadataTableType } from '../metadata-tables/index.js';

export const metadataTables: readonly MetadataTableType[] = [
  'snapshots',
  'history',
  'refs',
  'metadata_log_entries',
  'files',
  'data_files',
  'delete_files',
  'entries',
  'manifests',
  'all_manifests',
  'all_files',
  'all_data_files',
  'all_delete_files',
  'all_entries',
  'partitions',
  'position_deletes',
];

export const incrementalOptions = [
  'from',
  'to',
  'branch',
  'where',
  'columns',
  'limit',
  'lineage',
];

export const selectionUsage = '[--snapshot ID | --ref NAME | --as-of TIME]';
