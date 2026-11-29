import { ManifestContent } from '../manifests/wire.js';
import type { ManifestFile } from '../manifests/index.js';
import { sameFileKeyMetadata } from '../encryption/index.js';
import type { FileIO } from '../io/file-io.js';
import type {
  TableMetadata,
  Snapshot,
  PartitionSpec,
  PartitionStatisticsFile,
} from '../metadata/index.js';
import type { PartitionProjection } from '../partition/projection.js';
import { snapshotAncestors } from '../metadata/index.js';
import { loadSnapshotManifests } from '../manifests/snapshot-manifests.js';
import type { ReadProjection } from '../io/read-projection.js';
import {
  loadManifest,
  readManifestWithoutMetrics,
  readManifestBytes,
  EntryStatus,
  FileContent,
} from '../manifests/index.js';
import type {
  ComputePartitionStatisticsOptions,
  PartitionStatistics,
} from './model.js';
import { statsSchema } from './schema.js';
import {
  readStatisticsFile,
  readStatisticsRow,
} from './read-file.js';
import {
  emptyStatistics,
  projectStatisticsPartition,
  updateTime,
  comparePartitions,
  statisticsKey,
} from './model.js';

/**
 * A reused manifest has the same entries and inheritance values in both
 * snapshots.
 */
function sameStatisticsManifest(
  left: ManifestFile,
  right: ManifestFile,
): boolean {
  return (
    left.partitionSpecId === right.partitionSpecId &&
    left.content === right.content &&
    left.snapshotId === right.snapshotId &&
    left.sequenceNumber === right.sequenceNumber &&
    left.length === right.length &&
    left.firstRowId === right.firstRowId &&
    left.addedFilesCount === right.addedFilesCount &&
    left.existingFilesCount === right.existingFilesCount &&
    left.deletedFilesCount === right.deletedFilesCount &&
    sameFileKeyMetadata(left.keyMetadata, right.keyMetadata)
  );
}

export async function incrementalPartitionStatistics(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  projection: PartitionProjection,
  manifests: ManifestFile[],
  specs: ReadonlyMap<number, PartitionSpec>,
  snapshots: ReadonlyMap<bigint, Snapshot>,
  options: ComputePartitionStatisticsOptions,
): Promise<PartitionStatistics[] | undefined> {
  if (
    projection.unfamiliar.size ||
    !snapshot['manifest-list'] ||
    !table['partition-statistics']?.length ||
    hasRowDeletes(manifests)
  ) {
    return;
  }
  const baseline = findStatisticsAncestor(
    table['partition-statistics'], snapshot, snapshots,
  );
  if (!baseline) {
    return;
  }
  const { ancestor, descriptor } = baseline;
  const prior = await loadSnapshotManifests(
    io,
    ancestor,
    table,
    options.encryption,
  );
  if (hasRowDeletes(prior)) {
    return;
  }

  const changes = planIncrementalChanges(prior, manifests);
  if (!changes) {
    return;
  }
  const v3 = table['format-version'] >= 3;
  const byKey = await readAncestorStatistics(
    io, table, descriptor, projection, specs, snapshots, options, v3, changes,
  );
  if (!byKey) {
    return;
  }
  const applied = await applyManifestChanges(
    io, projection, specs, snapshots, v3, byKey, changes,
  );
  if (!applied) {
    return;
  }
  const rows = [...byKey.values()];
  for (const row of rows) {
    row.total_record_count = row.data_record_count;
  }
  return rows.sort((a, b) => comparePartitions(projection.fields, a, b));
}

// Row-delete applicability can change on unchanged files. Re-plan those
// snapshots in full.
function hasRowDeletes(files: readonly ManifestFile[]): boolean {
  return files.some(
    (file) =>
      file.content === ManifestContent.Deletes &&
      (file.addedFilesCount !== 0 || file.existingFilesCount !== 0),
  );
}

function findStatisticsAncestor(
  files: readonly PartitionStatisticsFile[],
  snapshot: Snapshot,
  snapshots: ReadonlyMap<bigint, Snapshot>,
): { ancestor: Snapshot; descriptor: PartitionStatisticsFile } | undefined {
  const registered = new Map(
    files.map((file) => [file['snapshot-id'], file]),
  );
  let ancestor: Snapshot | undefined;
  let descriptor: PartitionStatisticsFile | undefined;
  const parent = snapshot['parent-snapshot-id'];
  for (const candidate of snapshotAncestors(
    parent === undefined ? undefined : snapshots.get(parent),
    snapshots,
  )) {
    descriptor = registered.get(candidate['snapshot-id']);
    if (descriptor) {
      ancestor = candidate;
      break;
    }
  }
  if (
    !ancestor?.['manifest-list'] ||
    !descriptor ||
    ancestor['schema-id'] !== snapshot['schema-id']
  ) {
    return;
  }
  return { ancestor, descriptor };
}

function planIncrementalChanges(
  prior: readonly ManifestFile[],
  manifests: readonly ManifestFile[],
) {
  // Foreign statistics can omit deleted-only partitions. Without tombstones,
  // the manifest list can
  // also tell us if the registered ancestor file covers the complete live
  // snapshot.
  let expectedFiles = 0;
  let expectedRows = 0n;
  for (const file of prior) {
    if (
      file.deletedFilesCount !== 0 ||
      file.addedFilesCount === null ||
      file.existingFilesCount === null ||
      file.addedRowsCount === null ||
      file.existingRowsCount === null
    ) {
      return;
    }
    expectedFiles += file.addedFilesCount + file.existingFilesCount;
    expectedRows += file.addedRowsCount + file.existingRowsCount;
  }

  const previous = new Map(prior.map((file) => [file.path, file]));
  const current = new Map(manifests.map((file) => [file.path, file]));
  if (previous.size !== prior.length || current.size !== manifests.length) {
    return;
  }
  const added = manifests.filter((file) => !previous.has(file.path));
  const removed = prior.filter((file) => !current.has(file.path));
  const bytes = (files: readonly ManifestFile[]) =>
    files.reduce((size, file) => size + file.length, 0n);
  if (
    added.length + removed.length >= manifests.length ||
    bytes(added) + bytes(removed) >= bytes(manifests) ||
    manifests.some((file) => {
      const old = previous.get(file.path);
      return old && !sameStatisticsManifest(old, file);
    })
  ) {
    return;
  }

  return { expectedFiles, expectedRows, added, removed };
}

async function readAncestorStatistics(
  io: FileIO,
  table: TableMetadata,
  descriptor: PartitionStatisticsFile,
  projection: PartitionProjection,
  specs: ReadonlyMap<number, PartitionSpec>,
  snapshots: ReadonlyMap<bigint, Snapshot>,
  options: ComputePartitionStatisticsOptions,
  v3: boolean,
  { expectedFiles, expectedRows }: {
    expectedFiles: number;
    expectedRows: bigint;
  },
): Promise<Map<string, PartitionStatistics> | undefined> {
  const byKey = new Map<string, PartitionStatistics>();
  const schema = statsSchema(table, projection.fields, false);
  const readOptions: ReadProjection = options.orc?.keyProvider
    ? { orc: { keyProvider: options.orc.keyProvider } }
    : {};
  let priorFiles = 0;
  let priorRows = 0n;
  for await (const raw of readStatisticsFile(
    io,
    descriptor,
    schema,
    readOptions,
  )) {
    const row = readStatisticsRow(raw);
    const id = statisticsKey(row.spec_id, row.partition);
    if (!canReuseStatisticsRow(row, id, byKey, specs)) {
      return;
    }
    const updated =
      row.last_updated_snapshot_id === null
        ? undefined
        : snapshots.get(row.last_updated_snapshot_id);
    if (!updated || BigInt(updated['timestamp-ms']) !== row.last_updated_at) {
      return;
    }
    priorFiles += row.data_file_count;
    priorRows += row.data_record_count;
    byKey.set(id, {
      ...emptyStatistics(row.partition, row.spec_id, v3),
      data_record_count: row.data_record_count,
      data_file_count: row.data_file_count,
      total_data_file_size_in_bytes: row.total_data_file_size_in_bytes,
      last_updated_at: row.last_updated_at,
      last_updated_snapshot_id: row.last_updated_snapshot_id,
    });
  }
  if (priorFiles !== expectedFiles || priorRows !== expectedRows) {
    return;
  }
  return byKey;
}

function canReuseStatisticsRow(
  row: PartitionStatistics,
  id: string,
  byKey: ReadonlyMap<string, PartitionStatistics>,
  specs: ReadonlyMap<number, PartitionSpec>,
): boolean {
  return !(
    row.data_record_count < 0n ||
    row.data_file_count <= 0 ||
    row.total_data_file_size_in_bytes < 0n ||
    byKey.has(id) ||
    !specs.has(row.spec_id) ||
    (row.total_record_count !== null &&
      row.total_record_count !== row.data_record_count) ||
    (row.position_delete_record_count ?? 0n) !== 0n ||
    (row.position_delete_file_count ?? 0) !== 0 ||
    (row.equality_delete_record_count ?? 0n) !== 0n ||
    (row.equality_delete_file_count ?? 0) !== 0 ||
    (row.dv_count ?? 0) !== 0
  );
}

interface ChangedPartitionTimes {
  lostLatest: Map<string, bigint>;
  replacementTimes: Map<string, bigint>;
  represented: Set<string>;
}

function recordChangeTime(
  row: PartitionStatistics,
  id: string,
  snapshotId: bigint | null,
  updated: Snapshot | undefined,
  sign: 1 | -1,
  { lostLatest, replacementTimes, represented }: ChangedPartitionTimes,
): boolean {
  if (sign < 0) {
    if (
      snapshotId !== null &&
      snapshotId === row.last_updated_snapshot_id &&
      row.last_updated_at !== null
    ) {
      lostLatest.set(id, row.last_updated_at);
    }
  } else {
    represented.add(id);
    if (updated) {
      const timestamp = BigInt(updated['timestamp-ms']);
      if (
        timestamp === row.last_updated_at &&
        snapshotId !== row.last_updated_snapshot_id
      ) {
        return false;
      }
      const latest = replacementTimes.get(id);
      if (latest === undefined || timestamp > latest) {
        replacementTimes.set(id, timestamp);
      }
      updateTime(row, updated);
    }
  }
  return true;
}

async function applyManifestChanges(
  io: FileIO,
  projection: PartitionProjection,
  specs: ReadonlyMap<number, PartitionSpec>,
  snapshots: ReadonlyMap<bigint, Snapshot>,
  v3: boolean,
  byKey: Map<string, PartitionStatistics>,
  { removed, added }: { removed: ManifestFile[]; added: ManifestFile[] },
): Promise<boolean> {
  const touched = new Set<string>();
  const lostLatest = new Map<string, bigint>();
  const replacementTimes = new Map<string, bigint>();
  const represented = new Set<string>();
  const times = { lostLatest, replacementTimes, represented };
  const apply = async (
    changed: ManifestFile[],
    sign: 1 | -1,
  ): Promise<boolean> => {
    for (const manifest of changed) {
      const spec = specs.get(manifest.partitionSpecId);
      if (!spec) {
        return false;
      }
      const names = new Map(
        spec.fields.map((field) => [field['field-id'], field.name]),
      );
      const entries = manifest.preview
        ? (await loadManifest(io, manifest, spec)).entries
        : readManifestWithoutMetrics(
            await readManifestBytes(io, manifest),
            manifest,
            spec,
          );
      for (const { file, status, snapshotId } of entries) {
        const partition = projectStatisticsPartition(
          projection,
          names,
          file.partition,
        );
        const id = statisticsKey(manifest.partitionSpecId, partition);
        let row = byKey.get(id);
        if (!row) {
          if (sign < 0) {
            return false;
          }
          row = emptyStatistics(partition, manifest.partitionSpecId, v3);
          byKey.set(id, row);
        }
        touched.add(id);
        const updated =
          snapshotId === null ? undefined : snapshots.get(snapshotId);
        if (!recordChangeTime(row, id, snapshotId, updated, sign, times)) {
          return false;
        }
        if (status === EntryStatus.Deleted) {
          continue;
        }
        if (file.content !== FileContent.Data) {
          return false;
        }
        row.data_record_count += BigInt(sign) * file.recordCount;
        row.data_file_count += sign;
        row.total_data_file_size_in_bytes += BigInt(sign) * file.fileSize;
      }
    }
    return true;
  };
  if (!(await apply(removed, -1)) || !(await apply(added, 1))) {
    return false;
  }
  for (const id of touched) {
    const row = byKey.get(id);
    if (
      !row ||
      row.data_record_count < 0n ||
      row.data_file_count < 0 ||
      row.total_data_file_size_in_bytes < 0n
    ) {
      return false;
    }
    if (row.data_file_count === 0 && !represented.has(id)) {
      if (
        row.data_record_count !== 0n ||
        row.total_data_file_size_in_bytes !== 0n
      ) {
        return false;
      }
      byKey.delete(id);
      continue;
    }
    const timestamp = lostLatest.get(id);
    const replacement = replacementTimes.get(id);
    if (
      timestamp !== undefined &&
      (replacement === undefined || timestamp > replacement)
    ) {
      return false;
    }
  }
  return true;
}
