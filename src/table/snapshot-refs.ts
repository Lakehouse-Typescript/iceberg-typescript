import { mainBranch } from '../metadata/schema/values.js';
import { IcebergError } from '../errors.js';
import { assertSnapshotRefsWritable } from '../metadata/snapshot/index.js';
import { validateRetention, type RefRetentionOptions }
  from '../metadata/snapshot/ref-retention.js';
import {
  snapshotsById,
  asLong,
  isSnapshotAncestor,
  selectSnapshot,
  snapshotAncestors,
  storedSnapshotRef,
} from '../metadata/index.js';
import type {
  LongLike,
  Snapshot,
  SnapshotReference,
  TableMetadata,
} from '../metadata/index.js';

export interface FastForwardBranchOptions {
  expectedSnapshotId?: LongLike;
  signal?: AbortSignal | undefined;
}

export interface SnapshotRefChanges {
  expectedHeads: [name: string, snapshotId: bigint | null][];
  updates: [name: string, ref: SnapshotReference | null][];
}

export function snapshotRef(
  table: TableMetadata,
  name: string,
): SnapshotReference | undefined {
  const stored = storedSnapshotRef(table, name);
  if (stored) {
    return stored;
  }
  const current = table['current-snapshot-id'];
  if (
    name === mainBranch &&
    current !== undefined &&
    current !== null &&
    current !== -1n
  ) {
    return { type: 'branch', 'snapshot-id': current };
  }
}

function namedRef(name: string, allowMain = false): void {
  if (
    typeof name !== 'string' || !name || (!allowMain && name === mainBranch)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      allowMain
        ? 'Choose a reference name'
        : 'Choose a non-main reference name',
    );
  }
}

function changes(
  table: TableMetadata,
  updates: SnapshotRefChanges['updates'],
  ...readRefs: string[]
): SnapshotRefChanges {
  const names = new Set([...updates.map(([name]) => name), ...readRefs]);
  return {
    updates,
    expectedHeads: Array.from(names, (name) => [
      name,
      snapshotRef(table, name)?.['snapshot-id'] ?? null,
    ]),
  };
}

export function planSetRef(
  table: TableMetadata,
  name: string,
  snapshotId: LongLike,
  type: SnapshotReference['type'],
  retention: RefRetentionOptions,
  create?: { ifNotExists: boolean },
): SnapshotRefChanges | undefined {
  namedRef(name, true);
  assertSnapshotRefsWritable(table);
  const old = snapshotRef(table, name);
  if (create && old) {
    if (create.ifNotExists && old.type === type) {
      return;
    }
    throw new IcebergError(
      'CATALOG_ALREADY_EXISTS', `Snapshot reference ${name} already exists`,
    );
  }
  const id = selectSnapshot(table, { snapshotId })['snapshot-id'];
  if (old && old.type !== type) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Cannot change reference ${name} from ${old.type} to ${type}`,
    );
  }
  const settings = validateRetention(type, retention);
  if (name === mainBranch) {
    if (id !== old?.['snapshot-id']) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Use rollback or fast-forward to move main',
      );
    }
    if (retention.maxRefAgeMs !== undefined) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'The main branch never expires',
      );
    }
    if (
      Object.entries(settings).every(
        ([key, value]) =>
          (key === 'max-snapshot-age-ms' || key === 'min-snapshots-to-keep') &&
          old[key] === value,
      )
    ) {
      return;
    }
  }
  return changes(table, [
    [name, { ...old, ...settings, type, 'snapshot-id': id }],
  ]);
}

export function planFastForward(
  table: TableMetadata,
  from: string,
  to: string,
  options: FastForwardBranchOptions,
): SnapshotRefChanges | undefined {
  namedRef(from, true);
  namedRef(to, true);
  if (from !== mainBranch) {
    assertSnapshotRefsWritable(table);
  }
  const source = snapshotRef(table, to);
  if (!source) {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown snapshot ref ${to}`);
  }
  const id = source['snapshot-id'];
  if (
    options.expectedSnapshotId !== undefined &&
    asLong(options.expectedSnapshotId, 'expected snapshot ID') !== id
  ) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Snapshot ref ${to} has moved. Expected ${options.expectedSnapshotId
        }, found ${id}`,
    );
  }
  const branch = snapshotRef(table, from);
  if (branch?.type === 'tag') {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Cannot fast-forward tag ${from}`,
    );
  }
  if (branch?.['snapshot-id'] === id) {
    return;
  }
  if (branch) {
    const snapshots = snapshotsById(table);
    if (
      !isSnapshotAncestor(snapshots.get(id), snapshots, branch['snapshot-id'])
    ) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Cannot fast-forward: ${from} is not an ancestor of ${to}`,
      );
    }
  }
  return changes(
    table,
    [[from, { ...branch, type: 'branch', 'snapshot-id': id }]],
    to,
  );
}

export function planRemoveRef(
  table: TableMetadata,
  name: string,
): SnapshotRefChanges {
  namedRef(name);
  assertSnapshotRefsWritable(table);
  if (!snapshotRef(table, name)) {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown snapshot ref ${name}`);
  }
  return changes(table, [[name, null]]);
}

export function planRenameBranch(
  table: TableMetadata,
  name: string,
  newName: string,
): SnapshotRefChanges {
  namedRef(name);
  namedRef(newName);
  assertSnapshotRefsWritable(table);
  const ref = snapshotRef(table, name);
  if (ref?.type !== 'branch') {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${name}`);
  }
  if (snapshotRef(table, newName)) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Snapshot ref ${newName} already exists`,
    );
  }
  return changes(table, [
    [newName, ref],
    [name, null],
  ]);
}

export function planRollback(
  table: TableMetadata,
  snapshotId: LongLike,
): SnapshotRefChanges | undefined {
  const target = selectSnapshot(table, {
    snapshotId: asLong(snapshotId, 'snapshotId'),
  });
  const id = target['snapshot-id'];
  const current = selectSnapshot(table);
  if (current?.['snapshot-id'] === id) {
    return;
  }
  const snapshots = snapshotsById(table);
  if (!isSnapshotAncestor(current, snapshots, id)) {
    throw new IcebergError(
      'INVALID_OPERATION',
      'Rollback target must be an ancestor of the current snapshot',
    );
  }
  return planPublishSnapshot(table, id);
}

export function rollbackSnapshotIdAt(
  table: TableMetadata,
  timestamp: LongLike | Date,
): bigint {
  const time = asLong(
    timestamp instanceof Date ? timestamp.getTime() : timestamp,
    'rollback timestamp',
  );
  const current = selectSnapshot(table);
  const snapshots = snapshotsById(table);
  let target: Snapshot | undefined;
  for (const snapshot of snapshotAncestors(current, snapshots)) {
    const stamp = snapshot['timestamp-ms'];
    if (
      stamp < time &&
      (target === undefined || stamp > target['timestamp-ms'])
    ) {
      target = snapshot;
    }
  }
  if (target === undefined) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `No ancestor snapshot strictly before ${time}`,
    );
  }
  return target['snapshot-id'];
}

export function planSetCurrentSnapshot(
  table: TableMetadata,
  snapshotId: LongLike,
): SnapshotRefChanges | undefined {
  const id = selectSnapshot(table, { snapshotId })['snapshot-id'];
  if (id !== table['current-snapshot-id']) {
    return planPublishSnapshot(table, id);
  }
}

export function planPublishSnapshot(
  table: TableMetadata,
  id: bigint,
  branch = mainBranch,
): SnapshotRefChanges {
  namedRef(branch, true);
  if (branch !== mainBranch) {
    assertSnapshotRefsWritable(table);
  }
  const current = snapshotRef(table, branch);
  if (current?.type === 'tag') {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Cannot publish to tag ${branch}`,
    );
  }
  return changes(table, [[
    branch,
    { ...current, type: 'branch', 'snapshot-id': id },
  ]]);
}
