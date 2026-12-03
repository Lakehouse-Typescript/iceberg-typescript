import { IcebergError } from '../../errors.js';
import {
  selectSnapshot,
  snapshotAncestors,
  snapshotsById,
} from '../../metadata/index.js';
import type { Snapshot, TableMetadata } from '../../metadata/index.js';
import { mainBranch } from '../../metadata/schema/values.js';
import { planPublishSnapshot } from '../snapshot-refs.js';
import type { SnapshotRefChanges } from '../snapshot-refs.js';

export interface ReplaySelection {
  source: Snapshot;
  head: Snapshot | undefined;
  base: Snapshot | undefined;
  intervening: Snapshot[];
  overwrite: boolean;
  wapId: string | undefined;
}

function assertNotPublished(
  ancestors: readonly Snapshot[],
  snapshotId: bigint,
  wapId: string | undefined,
  branch: string,
): void {
  for (const snapshot of ancestors) {
    if (
      snapshot['snapshot-id'] === snapshotId ||
      snapshot.summary?.['source-snapshot-id'] === String(snapshotId)
    ) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Snapshot ${snapshotId} is already published on ${branch}`,
      );
    }
    if (
      wapId &&
      (snapshot.summary?.['wap.id'] === wapId ||
        snapshot.summary?.['published-wap-id'] === wapId)
    ) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `WAP ID ${wapId} is already published on ${branch}`,
      );
    }
  }
}

export function selectCherryPick(
  table: TableMetadata,
  snapshotId: bigint,
  branch = mainBranch,
): ReplaySelection | { fastForward: SnapshotRefChanges } {
  const snapshots = snapshotsById(table);
  const source = snapshots.get(snapshotId);
  if (!source) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Cannot cherry-pick unknown snapshot ${snapshotId}`,
    );
  }
  const head = selectSnapshot(table, { ref: branch });
  const ancestors = Array.from(snapshotAncestors(head, snapshots));
  const wapId = source.summary?.['wap.id'];
  assertNotPublished(ancestors, snapshotId, wapId, branch);
  const parent = source['parent-snapshot-id'];
  if (parent === head?.['snapshot-id']) {
    return { fastForward: planPublishSnapshot(table, snapshotId, branch) };
  }

  const operation = source.summary?.operation;
  const overwrite =
    operation === 'overwrite' &&
    source.summary?.['replace-partitions']?.toLowerCase() === 'true';
  if (operation !== 'append' && !overwrite) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Snapshot ${snapshotId} requires a fast-forward`,
    );
  }
  const parentIndex =
    parent === undefined
      ? ancestors.length
      : ancestors.findIndex((snapshot) => snapshot['snapshot-id'] === parent);
  if (overwrite && parentIndex < 0) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Overwrite snapshot ${snapshotId} must be based on ` +
        `an ancestor of ${branch}`,
    );
  }
  return {
    source,
    head,
    base: parent === undefined ? undefined : snapshots.get(parent),
    intervening: overwrite ? ancestors.slice(0, parentIndex) : [],
    overwrite,
    wapId,
  };
}
