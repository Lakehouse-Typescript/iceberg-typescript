import type { ContentFileDescriptor, Partition } from '../manifests/model.js';
import { FileContent } from '../manifests/wire.js';
import type { SnapshotSelection, Snapshot } from '../metadata/index.js';
import type { OrcKeyOptions } from '../orc/read/encryption.js';
import type { ColumnReference } from '../metadata/schema/fields.js';
import type { Predicate } from '../predicate/index.js';
import type { EncryptionOptions } from '../encryption/index.js';
import type { StatisticsCommitOptions } from '../metrics/table-statistics.js';
import type { WriteFormat } from '../write/index.js';
import type {
  StatisticsPartitionField,
  PartitionProjection,
} from '../partition/projection.js';
import { compareValues } from '../metrics/index.js';
import { partitionKey, primitiveValue } from '../values/index.js';

export interface PartitionStatistics {
  partition: Partition;
  spec_id: number;
  data_record_count: bigint;
  data_file_count: number;
  total_data_file_size_in_bytes: bigint;
  position_delete_record_count: bigint | null;
  position_delete_file_count: number | null;
  equality_delete_record_count: bigint | null;
  equality_delete_file_count: number | null;
  total_record_count: bigint | null;
  last_updated_at: bigint | null;
  last_updated_snapshot_id: bigint | null;
  dv_count?: number;
}

export interface ReadPartitionStatisticsOptions extends SnapshotSelection {
  orc?: OrcKeyOptions;
  signal?: AbortSignal | undefined;
}

export interface PartitionStatisticsScanOptions
  extends ReadPartitionStatisticsOptions {
  columns?: readonly ColumnReference[];
  where?: Predicate;
}

export interface ComputePartitionStatisticsOptions
  extends ReadPartitionStatisticsOptions {
  exact?: boolean;
  encryption?: EncryptionOptions;
}

export interface WritePartitionStatisticsOptions
  extends ComputePartitionStatisticsOptions, StatisticsCommitOptions {
  format?: WriteFormat;
}

export interface CollectedPartitionStatistics extends PartitionStatistics {
  position_delete_record_count: bigint;
  position_delete_file_count: number;
  equality_delete_record_count: bigint;
  equality_delete_file_count: number;
}

export function applyContentFileStatistics(
  stats: PartitionStatistics,
  file: ContentFileDescriptor,
  sign: 1 | -1 = 1,
): boolean {
  const direction = BigInt(sign);
  if (file.content === FileContent.Data) {
    stats.data_record_count += direction * file.recordCount;
    stats.data_file_count += sign;
    stats.total_data_file_size_in_bytes += direction * file.fileSize;
    if (file.deletionVector) {
      stats.position_delete_record_count =
        (stats.position_delete_record_count ?? 0n) +
        direction * file.deletionVector.cardinality;
      stats.dv_count = (stats.dv_count ?? 0) + sign;
      return true;
    }
    return false;
  }
  if (file.content === FileContent.PositionDeletes) {
    stats.position_delete_record_count =
      (stats.position_delete_record_count ?? 0n) +
      direction * file.recordCount;
    if (file.format === 'PUFFIN') {
      stats.dv_count = (stats.dv_count ?? 0) + sign;
    } else {
      stats.position_delete_file_count =
        (stats.position_delete_file_count ?? 0) + sign;
    }
  } else {
    stats.equality_delete_record_count =
      (stats.equality_delete_record_count ?? 0n) +
      direction * file.recordCount;
    stats.equality_delete_file_count =
      (stats.equality_delete_file_count ?? 0) + sign;
  }
  return true;
}

export function updateTime(
  stats: PartitionStatistics,
  snapshot: Snapshot | undefined,
): void {
  if (!snapshot) {
    return;
  }
  const timestamp = BigInt(snapshot['timestamp-ms']);
  if (stats.last_updated_at === null || timestamp > stats.last_updated_at) {
    stats.last_updated_at = timestamp;
    stats.last_updated_snapshot_id = snapshot['snapshot-id'];
  }
}

export function comparePartitions(
  fields: readonly StatisticsPartitionField[],
  a: PartitionStatistics,
  b: PartitionStatistics,
): number {
  for (const { name, type } of fields) {
    const left = a.partition[name];
    const right = b.partition[name];
    if (left == null && right == null) {
      continue;
    }
    if (left == null) {
      return -1;
    }
    if (right == null) {
      return 1;
    }
    const comparison = compareValues(type, left, right);
    if (comparison !== 0) {
      return comparison;
    }
  }
  return a.spec_id - b.spec_id;
}

export function projectStatisticsPartition(
  projection: PartitionProjection,
  names: ReadonlyMap<number, string>,
  partition: Partition,
): Partition {
  return Object.fromEntries(
    projection.fields.map((field) => {
      const name = names.get(field.id);
      const value = name === undefined ? null : (partition[name] ?? null);
      const projected =
        value == null || projection.unfamiliar.has(field.id)
          ? value
          : primitiveValue(field.type, value);
      return [
        field.name,
        projected instanceof Uint8Array ? new Uint8Array(projected) : projected,
      ];
    }),
  );
}

export function emptyStatistics(
  partition: Partition,
  specId: number,
  v3: boolean,
): CollectedPartitionStatistics {
  return {
    partition,
    spec_id: specId,
    data_record_count: 0n,
    data_file_count: 0,
    total_data_file_size_in_bytes: 0n,
    position_delete_record_count: 0n,
    position_delete_file_count: 0,
    equality_delete_record_count: 0n,
    equality_delete_file_count: 0,
    total_record_count: 0n,
    last_updated_at: null,
    last_updated_snapshot_id: null,
    ...(v3 && { dv_count: 0 }),
  };
}

export function statisticsKey(specId: number, partition: Partition): string {
  return `${specId}:${partitionKey(partition)}`;
}
