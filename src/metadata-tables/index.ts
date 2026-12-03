import {
  hasLegacySpecs, recoverLegacySpecs,
} from '../manifests/legacy-specs.js';
import type { FileIO } from '../io/files/file-io.js';
import type { TableMetadata } from '../metadata/index.js';
import { IcebergError } from '../errors.js';
import { computePartitionStatistics } from '../partition-statistics/index.js';
import { selectSnapshot } from '../metadata/index.js';
import {
  cancellableReadIterator,
  withReadSignal,
} from '../io/files/file-io.js';
import type {
  MetadataTableType,
  MetadataScanOptions,
  MetadataPartitionRow,
  MetadataRow,
  MetadataTableRows,
} from './types.js';
import { tableRows, micros } from './history.js';
import { manifestRows } from './manifest-rows.js';

export type {
  MetadataScanOptions,
  MetadataSnapshotRow,
  MetadataHistoryRow,
  MetadataRefRow,
  MetadataLogRow,
  MetadataManifestRow,
  MetadataFileRow,
  MetadataReadableColumnMetrics,
  MetadataReadableMetrics,
  MetadataEntryRow,
  MetadataPositionDeleteRow,
  MetadataPartitionRow,
  MetadataTableRows,
  MetadataTableType,
} from './types.js';

async function* metadataRows(
  io: FileIO,
  table: TableMetadata,
  location: string | undefined,
  type: MetadataTableType,
  options: MetadataScanOptions,
): AsyncGenerator<MetadataRow, void, unknown> {
  options.signal?.throwIfAborted();
  const historical = type.startsWith('all_');
  const staticTable =
    type === 'snapshots' ||
    type === 'history' ||
    type === 'refs' ||
    type === 'metadata_log_entries';
  if (
    (historical || staticTable) &&
    (options.snapshotId !== undefined ||
      options.asOf !== undefined ||
      options.ref !== undefined)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Metadata table ${type} describes all retained metadata`,
    );
  }
  if (staticTable) {
    for (const row of tableRows(table, location, type)) {
      options.signal?.throwIfAborted();
      yield row;
    }
    return;
  }
  const selected = historical ? undefined : selectSnapshot(table, options);
  const retained = table.snapshots ?? [];
  const selectedSnapshots = selected ? [selected] : [];
  if (hasLegacySpecs(table)) {
    table = await recoverLegacySpecs(io, table, {
      ...options, snapshots: historical ? retained : selectedSnapshots,
    });
  }
  if (type === 'partitions') {
    yield* partitionRows(io, table, options);
    return;
  }
  if (
    ![
      'manifests',
      'all_manifests',
      'entries',
      'all_entries',
      'files',
      'all_files',
      'data_files',
      'all_data_files',
      'delete_files',
      'all_delete_files',
      'position_deletes',
    ].includes(type)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown metadata table ${type}`,
    );
  }
  let snapshots: typeof retained;
  if (historical) {
    if (type === 'all_manifests') {
      snapshots = retained;
    } else {
      snapshots = retained.toReversed();
    }
  } else {
    snapshots = selectedSnapshots;
  }
  yield* manifestRows(io, table, snapshots, type, options);
}


async function* partitionRows(
  io: FileIO,
  table: TableMetadata,
  options: MetadataScanOptions,
): AsyncGenerator<MetadataPartitionRow, void, unknown> {
  for (const stats of await computePartitionStatistics(io, table, options)) {
    options.signal?.throwIfAborted();
    const {
      data_record_count: dataRecordCount,
      data_file_count: dataFileCount,
      ...partition
    } = stats;
    if (
      !dataFileCount &&
      !stats.position_delete_file_count &&
      !stats.equality_delete_file_count &&
      !stats.dv_count
    ) {
      continue;
    }
    yield {
      ...partition,
      record_count: dataRecordCount,
      file_count: dataFileCount,
      last_updated_at:
        stats.last_updated_at === null ? null : micros(stats.last_updated_at),
    };
  }
}

export function scanMetadata<K extends MetadataTableType>(
  io: FileIO,
  table: TableMetadata,
  metadataLocation: string | undefined,
  type: K,
  options?: MetadataScanOptions,
): AsyncGenerator<MetadataTableRows[K], void, unknown>;
export function scanMetadata(
  io: FileIO,
  table: TableMetadata,
  metadataLocation: string | undefined,
  type: MetadataTableType,
  options: MetadataScanOptions = {},
): AsyncGenerator<MetadataRow, void, unknown> {
  return cancellableReadIterator(options.signal, (signal) =>
    metadataRows(withReadSignal(io, signal), table, metadataLocation, type, {
      ...options,
      signal,
    }),
  );
}
