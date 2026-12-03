import { mainBranch } from '../../../metadata/schema/values.js';
import { asLong } from '../../../metadata/index.js';
import type { TableMetadata } from '../../../metadata/index.js';
import { snapshotRef } from '../../../table/snapshot-refs.js';
import { catalogError } from '../../errors.js';
import type { stageSnapshot } from './stage-snapshot.js';

export function recordDraftSnapshot(
  base: TableMetadata,
  branch: string,
  receipt: Awaited<ReturnType<typeof stageSnapshot>>,
  stageOnly?: boolean,
): TableMetadata {
  const { snapshot, keys } = receipt;
  const id = snapshot['snapshot-id'];
  const time = snapshot['timestamp-ms'];
  const state: TableMetadata = {
    ...base,
    snapshots: [...(base.snapshots ?? []), snapshot],
    'last-updated-ms': time,
  };
  if (snapshot['sequence-number'] !== undefined) {
    state['last-sequence-number'] = snapshot['sequence-number'];
  }
  if (snapshot['first-row-id'] !== undefined) {
    const addedRows = snapshot['added-rows'];
    if (addedRows === undefined) {
      throw catalogError(
        'INTERNAL_ERROR',
        'Snapshot with a first row ID must include added rows',
      );
    }
    state['next-row-id'] = asLong(
      snapshot['first-row-id'] + addedRows,
      'next row ID',
    );
  }
  if (keys) {
    state['encryption-keys'] = [
      ...(base['encryption-keys'] ?? []),
      ...keys.added,
    ];
  }
  if (!stageOnly) {
    state.refs = {
      ...base.refs,
      [branch]: {
        ...snapshotRef(base, branch),
        type: 'branch',
        'snapshot-id': id,
      },
    };
    if (branch === mainBranch) {
      state['current-snapshot-id'] = id;
      state['snapshot-log'] = [
        ...(base['snapshot-log'] ?? []),
        { 'snapshot-id': id, 'timestamp-ms': time },
      ];
    }
  }
  return state;
}
