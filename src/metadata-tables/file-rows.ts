import { ManifestContent } from '../manifests/wire.js';
import type {
  ManifestFile,
  ContentFileDescriptor,
  ManifestEntry,
} from '../manifests/index.js';
import type { Snapshot, TableMetadata } from '../metadata/index.js';
import { scanSchema } from '../scan/planning/manifest-pruning.js';
import { metricsColumns, hasBounds, decodeSingleValue }
  from '../metrics/index.js';
import type {
  MetadataManifestRow,
  MetadataEntryRow,
  MetadataFileRow,
  MetadataScanOptions,
  MetadataReadableMetrics,
  MetricBound,
} from './types.js';

export function manifestRow(manifest: ManifestFile): MetadataManifestRow {
  const data = manifest.content === ManifestContent.Data;
  return {
    content: manifest.content,
    path: manifest.path,
    length: manifest.length,
    partition_spec_id: manifest.partitionSpecId,
    added_snapshot_id: manifest.snapshotId,
    added_data_files_count: data ? manifest.addedFilesCount : 0,
    existing_data_files_count: data ? manifest.existingFilesCount : 0,
    deleted_data_files_count: data ? manifest.deletedFilesCount : 0,
    added_delete_files_count: data ? 0 : manifest.addedFilesCount,
    existing_delete_files_count: data ? 0 : manifest.existingFilesCount,
    deleted_delete_files_count: data ? 0 : manifest.deletedFilesCount,
    partition_summaries:
      manifest.partitions?.map((summary) => ({
        contains_null: summary.containsNull,
        contains_nan: summary.containsNaN,
        lower_bound: summary.lowerBound,
        upper_bound: summary.upperBound,
      })) ?? null,
  };
}

function fileRow(
  file: ContentFileDescriptor,
  specId: number,
): MetadataEntryRow['data_file'] {
  return {
    content: file.content,
    file_path: file.path,
    file_format: file.format,
    spec_id: specId,
    partition: file.partition,
    record_count: file.recordCount,
    file_size_in_bytes: file.fileSize,
    column_sizes: file.columnSizes ?? null,
    value_counts: file.valueCounts ?? null,
    null_value_counts: file.nullCounts ?? null,
    nan_value_counts: file.nanCounts ?? null,
    lower_bounds: file.lowerBounds ?? null,
    upper_bounds: file.upperBounds ?? null,
    split_offsets: file.splitOffsets ?? null,
    equality_ids: file.equalityIds ?? null,
    sort_order_id: file.sortOrderId ?? null,
    first_row_id: file.firstRowId ?? null,
    referenced_data_file: file.referencedDataFile ?? null,
    content_offset: file.contentOffset ?? null,
    content_size_in_bytes: file.contentSize ?? null,
  };
}

type ReadableColumn = Pick<
  ReturnType<typeof metricsColumns>[number],
  'id' | 'type'
> & { name: string };

function readableMetrics(
  file: ContentFileDescriptor,
  columns: readonly ReadableColumn[],
): MetadataReadableMetrics {
  return Object.fromEntries(
    columns.map(({ id, name, type }) => {
      const bound = (bytes: Uint8Array | undefined): MetricBound =>
        bytes === undefined || !hasBounds(type)
          ? null
          : decodeSingleValue(type, bytes);
      return [
        name,
        {
          column_size: file.columnSizes?.get(id) ?? null,
          value_count: file.valueCounts?.get(id) ?? null,
          null_value_count: file.nullCounts?.get(id) ?? null,
          nan_value_count: file.nanCounts?.get(id) ?? null,
          lower_bound: bound(file.lowerBounds?.get(id)),
          upper_bound: bound(file.upperBounds?.get(id)),
        },
      ];
    }),
  );
}

export function entryRow(
  entry: ManifestEntry,
  specId: number,
  metricsFor: (file: ContentFileDescriptor) => MetadataReadableMetrics,
): MetadataEntryRow {
  return {
    status: entry.status,
    snapshot_id: entry.snapshotId,
    sequence_number: entry.dataSequenceNumber,
    file_sequence_number: entry.fileSequenceNumber,
    data_file: fileRow(entry.file, specId),
    get readable_metrics() {
      return metricsFor(entry.file);
    },
  };
}

export function readableMetricsReader(
  table: TableMetadata,
  options: MetadataScanOptions,
): (
  snapshot: Snapshot,
  file: ContentFileDescriptor,
) => MetadataReadableMetrics {
  let columnMetrics: ReadableColumn[] | undefined;
  return (snapshot, file) => {
    // Historical scans use the snapshot schema. Field IDs keep reused names
    // distinct.
    columnMetrics ??= metricsColumns(scanSchema(table, snapshot, options))
      .map(({ id, type, path }) => ({
        id,
        type,
        name: path
          .map(({ name }) =>
            /[."]/.test(name) ? JSON.stringify(name) : name,
          )
          .join('.'),
      }))
      .sort((a, b) => {
        if (a.name < b.name) {
          return -1;
        }
        if (a.name > b.name) {
          return 1;
        }
        return 0;
      });
    return readableMetrics(file, columnMetrics);
  };
}

export function readableFileRow(
  file: ContentFileDescriptor,
  specId: number,
  metricsFor: (file: ContentFileDescriptor) => MetadataReadableMetrics,
): MetadataFileRow {
  return {
    ...fileRow(file, specId),
    get readable_metrics() {
      return metricsFor(file);
    },
  };
}
