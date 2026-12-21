import { CommitConflictError } from '../commit/errors.js';
import type { LongLike, TableMetadata } from '../metadata/index.js';
import {
  matchesExpectedSnapshot,
  writeBranchSnapshot,
} from '../metadata/snapshot/index.js';

export interface ExpectedSnapshotOptions {
  /** Require the branch head to match. Use null when it has no snapshot. */
  expectedSnapshotId?: LongLike | null | undefined;
}

export function assertExpectedSnapshot(
  metadata: TableMetadata,
  branch: string,
  expectedSnapshotId: LongLike | null | undefined,
  operation: string,
): void {
  if (expectedSnapshotId === undefined) {
    return;
  }
  const parent = writeBranchSnapshot(metadata, branch);
  if (!matchesExpectedSnapshot(
    parent, expectedSnapshotId, 'expected snapshot ID',
  )) {
    throw new CommitConflictError(`${operation} branch head changed`);
  }
}
