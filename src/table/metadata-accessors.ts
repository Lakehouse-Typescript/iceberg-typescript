import { mainBranch } from '../metadata/schema/values.js';
import type {
  DeepReadonly,
  PartitionSpec,
  Snapshot,
  SnapshotReference,
  TableMetadata,
} from '../metadata/types.js';
import { defaultPartitionSpec } from '../partition/spec.js';

const emptyProperties = Object.freeze({});

export function tableLocation(metadata: DeepReadonly<TableMetadata>): string {
  return metadata.location;
}

export function tableUuid(
  metadata: DeepReadonly<TableMetadata>,
): string | undefined {
  return metadata['table-uuid'];
}

export function tableProperties(
  metadata: DeepReadonly<TableMetadata>,
): Readonly<Record<string, string>> {
  return metadata.properties ?? emptyProperties;
}

export function currentSnapshot(
  metadata: DeepReadonly<TableMetadata>,
): DeepReadonly<Snapshot> | undefined {
  const id = metadata['current-snapshot-id'];
  if (id == null || id === -1n) {
    return;
  }
  return metadata.snapshots?.find((snapshot) => snapshot['snapshot-id'] === id);
}

export function currentPartitionSpec(
  metadata: DeepReadonly<TableMetadata>,
): DeepReadonly<PartitionSpec> {
  return defaultPartitionSpec(metadata);
}

export function tableRefs(
  metadata: DeepReadonly<TableMetadata>,
): DeepReadonly<Record<string, SnapshotReference>> {
  const refs = { ...metadata.refs };
  const id = metadata['current-snapshot-id'];
  if (id != null && id !== -1n && refs[mainBranch] === undefined) {
    refs[mainBranch] = { type: 'branch', 'snapshot-id': id };
  }
  return Object.freeze(refs);
}
