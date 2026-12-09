import type { TableMetadata } from '../types.js';

const snapshotsWithRowIds = new WeakMap<object, ReadonlySet<bigint>>();

export function snapshotHasAssignedRowIds(
  metadata: Pick<TableMetadata, 'snapshots'>,
  snapshotId: bigint | null | undefined,
): boolean {
  if (snapshotId == null) {
    return true;
  }
  let withIds = snapshotsWithRowIds.get(metadata);
  if (!withIds) {
    withIds = new Set((metadata.snapshots ?? [])
      .filter((snapshot) => snapshot['first-row-id'] != null)
      .map((snapshot) => snapshot['snapshot-id']));
    snapshotsWithRowIds.set(metadata, withIds);
  }
  return withIds.has(snapshotId);
}
