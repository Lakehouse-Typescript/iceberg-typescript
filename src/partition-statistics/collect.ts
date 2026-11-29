import type { FileIO } from '../io/file-io.js';
import type {
  Field,
  PartitionSpec,
  Primitive,
  Snapshot,
  TableMetadata,
} from '../metadata/index.js';
import { selectSnapshot, partitionSpecsById } from '../metadata/index.js';
import { withReadSignal } from '../io/file-io.js';
import {
  partitionProjection,
  collectStoredTypes,
  needsStoredTypes,
  resolvePartitionFields,
} from '../partition/projection.js';
import type { PartitionProjection } from '../partition/projection.js';
import { recoverHistoricalTypes } from '../partition/projection-history.js';
import type {
  ContentFileDescriptor, ManifestEntry, ManifestReadDescriptor,
} from '../manifests/index.js';
import { isKnownTransform, primitiveValue } from '../values/index.js';
import { loadSnapshotManifests } from '../manifests/snapshot-manifests.js';
import { isBuiltInLocalRangeRead } from '../io/local/file-io.js';
import { IcebergError } from '../errors.js';
import {
  manifestKey,
  loadManifest,
  readManifestBytes,
  manifestPartitionTypes,
  manifestEntries,
  readManifestWithoutMetrics,
  EntryStatus,
  FileContent,
} from '../manifests/index.js';
import { decodeInternalAvro } from '../avro/container.js';
import { shareDecodedManifest } from '../scan/manifest-cache.js';
import type { FileScanTask } from '../scan/planning.js';
import { planFiles } from '../scan/planning/file-plans.js';
import { scanRowsWithPosition } from '../scan/index.js';
import type {
  ComputePartitionStatisticsOptions,
  PartitionStatistics,
  CollectedPartitionStatistics,
} from './model.js';
import {
  incrementalPartitionStatistics,
} from './incremental.js';
import {
  emptyStatistics,
  projectStatisticsPartition,
  updateTime,
  comparePartitions,
  statisticsKey,
} from './model.js';
import { recoverStatisticsTypes } from './schema.js';

export async function computePartitionStatistics(
  io: FileIO,
  table: TableMetadata,
  options: ComputePartitionStatisticsOptions = {},
): Promise<PartitionStatistics[]> {
  options.signal?.throwIfAborted();
  const snapshot = selectSnapshot(table, options);
  if (!snapshot) {
    return [];
  }
  return (
    await collectPartitionStatistics(
      withReadSignal(io, options.signal),
      table,
      snapshot,
      options,
    )
  ).rows;
}

export async function collectPartitionStatistics(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  options: ComputePartitionStatisticsOptions,
  forWrite = false,
): Promise<{ fields: Field[]; rows: PartitionStatistics[] }> {
  const projection = partitionProjection(table);
  const v3 = table['format-version'] >= 3;
  const snapshots = new Map(
    (table.snapshots ?? []).map((item) => [item['snapshot-id'], item]),
  );
  const specs = partitionSpecsById(table);
  const manifests = await loadSnapshotManifests(
    io,
    snapshot,
    table,
    options.encryption,
  );
  if (table['partition-statistics']?.length) {
    // Ancestor statistics are optional. If unusable, compute from the target
    // manifests.
    const incremental = await incrementalPartitionStatistics(
      io,
      table,
      snapshot,
      projection,
      manifests,
      specs,
      snapshots,
      options,
    ).catch(() => {
      options.signal?.throwIfAborted();
      return undefined;
    });
    if (incremental) {
      return { fields: projection.fields, rows: incremental };
    }
  }
  const { byPartition, hasDeletes, storedTypes, examined } =
    await collectManifestTotals(
      io, projection, manifests, specs, snapshots, v3,
    );
  if (hasDeletes) {
    await countVisibleRows(io, table, snapshot, options, byPartition);
  } else {
    for (const stats of byPartition.values()) {
      stats.total_record_count = stats.data_record_count;
    }
  }
  const rows = Array.from(byPartition.values());
  if (forWrite && rows.length && projection.unfamiliar.size > 0) {
    await recoverHistoricalTypes(
      io,
      table,
      specs,
      projection.unfamiliar,
      storedTypes,
      examined,
      { ...options, snapshot },
    );
    await recoverStatisticsTypes(
      io,
      table,
      projection.unfamiliar,
      storedTypes,
      options,
    );
    for (const spec of specs.values()) {
      for (const field of spec.fields) {
        const id = field['field-id'];
        if (
          projection.unfamiliar.has(id) &&
          !storedTypes.has(id) &&
          !isKnownTransform(field.transform)
        ) {
          throw new IcebergError(
            'INVALID_METADATA',
            `Cannot determine stored type of partition field ID ${id}`,
          );
        }
      }
    }
  }
  const fields = resolvePartitionFields(projection, (id) =>
    storedTypes.get(id),
  );
  for (const field of fields) {
    if (projection.unfamiliar.has(field.id)) {
      for (const row of rows) {
        const value = row.partition[field.name];
        if (value != null) {
          row.partition[field.name] = primitiveValue(field.type, value);
        }
      }
    }
  }
  return { fields, rows: rows.sort((a, b) => comparePartitions(fields, a, b)) };
}

async function collectManifestTotals(
  io: FileIO,
  projection: PartitionProjection,
  manifests: readonly ManifestReadDescriptor[],
  specs: ReadonlyMap<number, PartitionSpec>,
  snapshots: ReadonlyMap<bigint, Snapshot>,
  v3: boolean,
) {
  const storedTypes = new Map<number, Primitive>();
  const examined = new Set<string>();
  const byPartition = new Map<string, CollectedPartitionStatistics>();
  let hasDeletes = false;
  const shareLocalManifests = isBuiltInLocalRangeRead(io);
  for (const manifest of manifests) {
    const spec = specs.get(manifest.partitionSpecId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown partition spec ${manifest.partitionSpecId}`,
      );
    }
    examined.add(manifestKey(manifest));
    const names = new Map(
      spec.fields.map((field) => [field['field-id'], field.name]),
    );
    const entries = await readStatisticsManifest(
      io, manifest, spec, projection.unfamiliar, storedTypes,
      shareLocalManifests,
    );
    for (const entry of entries) {
      const { file } = entry;
      const id = statisticsKey(manifest.partitionSpecId, file.partition);
      let stats = byPartition.get(id);
      if (!stats) {
        stats = emptyStatistics(
          projectStatisticsPartition(projection, names, file.partition),
          manifest.partitionSpecId,
          v3,
        );
        byPartition.set(id, stats);
      }
      const modified = entry.modifiedSnapshotId ?? entry.snapshotId;
      if (modified !== null) {
        updateTime(stats, snapshots.get(modified));
      }
      if (entry.status === EntryStatus.Deleted) {
        continue;
      }
      if (addFileTotals(stats, file)) {
        hasDeletes = true;
      }
    }
  }
  return { byPartition, hasDeletes, storedTypes, examined };
}

async function readStatisticsManifest(
  io: FileIO,
  manifest: ManifestReadDescriptor,
  spec: PartitionSpec,
  unfamiliar: ReadonlySet<number>,
  storedTypes: Map<number, Primitive>,
  shareLocalManifests: boolean,
): Promise<Iterable<ManifestEntry, unknown, unknown>> {
  if (manifest.decoded || manifest.preview) {
    const loaded = await loadManifest(io, manifest, spec);
    const types = loaded.historicalLayout?.types;
    if (types) {
      collectStoredTypes(spec, types, unfamiliar, storedTypes);
    }
    return loaded.entries;
  }
  const bytes = await readManifestBytes(io, manifest);
  if (needsStoredTypes(spec, unfamiliar)) {
    const container = decodeInternalAvro(bytes);
    collectStoredTypes(
      spec,
      manifestPartitionTypes(container.schema, spec),
      unfamiliar,
      storedTypes,
    );
    return manifestEntries(container, manifest, spec, false);
  }
  const decode = () => readManifestWithoutMetrics(bytes, manifest, spec);
  return shareLocalManifests && manifest.keyMetadata == null
    ? shareDecodedManifest(manifest, spec, bytes, true, decode)
    : decode();
}

function addFileTotals(
  stats: CollectedPartitionStatistics,
  file: ContentFileDescriptor,
): boolean {
  if (file.content === FileContent.Data) {
    stats.data_record_count += file.recordCount;
    stats.data_file_count++;
    stats.total_data_file_size_in_bytes += file.fileSize;
    if (file.deletionVector) {
      stats.position_delete_record_count += file.deletionVector.cardinality;
      stats.dv_count = (stats.dv_count ?? 0) + 1;
      return true;
    }
    return false;
  }
  if (file.content === FileContent.PositionDeletes) {
    stats.position_delete_record_count += file.recordCount;
    if (file.format === 'PUFFIN') {
      stats.dv_count = (stats.dv_count ?? 0) + 1;
    } else {
      stats.position_delete_file_count++;
    }
  } else {
    stats.equality_delete_record_count += file.recordCount;
    stats.equality_delete_file_count++;
  }
  return true;
}

async function countVisibleRows(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  options: ComputePartitionStatisticsOptions,
  byPartition: ReadonlyMap<string, CollectedPartitionStatistics>,
): Promise<void> {
  const read = {
    snapshotId: snapshot['snapshot-id'],
    encryption: options.encryption,
    ...(options.orc && { orc: options.orc }),
  };
  const exactTasks: FileScanTask[] = [];
  const statisticsFor = (
    task: FileScanTask,
  ): CollectedPartitionStatistics => {
    const id = statisticsKey(task.specId, task.file.partition);
    const stats = byPartition.get(id);
    if (!stats) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing partition statistics for ${task.file.path}`,
      );
    }
    return stats;
  };
  for (const task of await planFiles(io, table, read)) {
    const stats = statisticsFor(task);
    if (task.deletes.some(({ file }) => file.format !== 'PUFFIN')) {
      if (options.exact) {
        exactTasks.push(task);
      } else {
        stats.total_record_count = null;
      }
    } else if (stats.total_record_count !== null) {
      const visible =
        task.file.recordCount - (task.deletes[0]?.file.recordCount ?? 0n);
      if (visible < 0n) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Deletion vector count exceeds records in ${task.file.path}`,
        );
      }
      stats.total_record_count += visible;
    }
  }
  if (exactTasks.length) {
    for await (const { task } of scanRowsWithPosition(
      io,
      table,
      { ...read, columns: [] },
      exactTasks,
    )) {
      const stats = statisticsFor(task);
      if (stats.total_record_count === null) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Missing exact partition row count',
        );
      }
      stats.total_record_count++;
    }
  }
}
