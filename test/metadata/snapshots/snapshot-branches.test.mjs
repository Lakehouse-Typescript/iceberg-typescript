import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  assertSnapshotRefsWritable,
  checkRefs,
  checkSnapshotLog,
  checkSnapshots,
  isSnapshotAncestor,
  matchesExpectedSnapshot,
  selectSnapshot,
  snapshotAncestors,
  snapshotsById,
  storedSnapshotRef,
  writeBranchSnapshot,
} from '../../../dist/metadata/snapshot/index.js';

function snapshot(id, extra = {}) {
  return {
    'snapshot-id': BigInt(id),
    'timestamp-ms': id,
    'manifest-list': `memory://snapshot-${id}`,
    ...extra,
  };
}

test('validates duplicate snapshots, v4 manifests, timestamps, and ancestry', () => {
  assert.throws(() => checkSnapshots({
    snapshots: [snapshot(1), snapshot(1)],
  }, 2), /Duplicate snapshot ID/);

  assert.throws(() => checkSnapshots({
    snapshots: [{
      'snapshot-id': 1n,
      'timestamp-ms': 1,
      'root-manifest': 'memory://root',
    }],
  }, 3), /Invalid root-manifest/);

  const root = (id, timestamp, extra = {}) => ({
    'snapshot-id': BigInt(id),
    'timestamp-ms': timestamp,
    'sequence-number': BigInt(id),
    'first-row-id': BigInt(id - 1),
    'added-rows': 1n,
    'root-manifest': `memory://root-${id}`,
    'root-size-in-bytes': 1n,
    summary: { operation: 'append' },
    ...extra,
  });
  assert.throws(() => checkSnapshots({
    'last-sequence-number': 2n,
    'next-row-id': 2n,
    snapshots: [root(1, 10), root(2, 10, { 'parent-snapshot-id': 1n })],
  }, 4), /timestamp must exceed its parent/);

  assert.throws(() => checkSnapshots({
    snapshots: [
      snapshot(1, { 'parent-snapshot-id': 2n }),
      snapshot(2, { 'parent-snapshot-id': 1n }),
    ],
  }, 1), /Cycle in snapshot ancestry/);
});

test('allows duplicate sequence numbers on parentless snapshots', () => {
  const first = snapshot(1, { 'sequence-number': 1n });
  const second = snapshot(2, { 'sequence-number': 1n });
  assert.doesNotThrow(() => checkSnapshots({
    snapshots: [first, second],
  }, 2));

  assert.throws(() => checkSnapshots({
    snapshots: [
      first,
      snapshot(2, {
        'sequence-number': 1n,
        'parent-snapshot-id': 1n,
      }),
    ],
  }, 2), /Duplicate snapshot sequence-number 1/);
});

test('validates snapshot log order and reference targets', () => {
  assert.throws(() => checkSnapshotLog({
    'snapshot-log': [
      { 'snapshot-id': 1n, 'timestamp-ms': 200_000 },
      { 'snapshot-id': 2n, 'timestamp-ms': 1 },
    ],
  }), /Snapshot log timestamps are out of order/);

  assert.throws(() => checkRefs({
    'current-snapshot-id': 1n,
    refs: { audit: { 'snapshot-id': 2n, type: 'branch' } },
  }, new Set([1n])), /Reference points to missing snapshot/);
  assert.throws(() => checkRefs({
    'current-snapshot-id': 1n,
    refs: { audit: { 'snapshot-id': 1n, type: 'commit' } },
  }, new Set([1n])), /Invalid reference type/);
  assert.throws(() => checkRefs({
    'current-snapshot-id': 2n,
  }, new Set([1n])), /Missing current snapshot/);
  assert.throws(() => checkRefs({
    'current-snapshot-id': 1n,
    refs: { main: { 'snapshot-id': 1n, type: 'tag' } },
  }, new Set([1n])), /Main branch and current snapshot must agree/);
});

test('selects snapshots by ID, ref, and time with explicit failures', () => {
  const first = snapshot(1);
  const second = snapshot(2);
  const metadata = {
    'current-snapshot-id': 2n,
    snapshots: [first, second],
    refs: { audit: { 'snapshot-id': 1n, type: 'branch' } },
    'snapshot-log': [
      { 'snapshot-id': 1n, 'timestamp-ms': 10 },
      { 'snapshot-id': 2n, 'timestamp-ms': 20 },
    ],
  };

  assert.equal(storedSnapshotRef(metadata, 'audit'), metadata.refs.audit);
  assert.equal(storedSnapshotRef(metadata, 'missing'), undefined);
  assert.equal(selectSnapshot(metadata), second);
  assert.equal(selectSnapshot(metadata, { snapshotId: 1n }), first);
  assert.equal(selectSnapshot(metadata, { ref: 'audit' }), first);
  assert.equal(selectSnapshot(metadata, { asOf: 15 }), first);
  assert.equal(selectSnapshot(metadata, { asOf: new Date(20) }), second);
  assert.equal(selectSnapshot({ ...metadata, 'current-snapshot-id': -1n }),
    undefined);
  assert.equal(matchesExpectedSnapshot(first, 1n, 'snapshot ID'), true);
  assert.equal(matchesExpectedSnapshot(undefined, null, 'snapshot ID'), true);
  assert.equal(matchesExpectedSnapshot(undefined, 1n, 'snapshot ID'), false);
  assert.equal(matchesExpectedSnapshot(first, undefined, 'snapshot ID'), true);

  assert.throws(
    () => selectSnapshot(metadata, { snapshotId: 1n, ref: 'audit' }),
    /Choose one of snapshotId, ref, or asOf/,
  );
  assert.throws(
    () => selectSnapshot(metadata, { ref: 'missing' }),
    /Unknown snapshot ref/,
  );
  assert.throws(
    () => selectSnapshot({ ...metadata, 'snapshot-log': undefined }, {
      asOf: 1,
    }),
    /No snapshot at or before/,
  );
  assert.throws(
    () => selectSnapshot({ ...metadata, snapshots: undefined }, {
      snapshotId: 1n,
    }),
    /Unknown snapshot 1/,
  );
});

test('checks writable branches and snapshot ancestry helpers', () => {
  assert.throws(
    () => assertSnapshotRefsWritable({ 'format-version': 1 }),
    /require Iceberg v2/,
  );
  assert.doesNotThrow(() =>
    assertSnapshotRefsWritable({ 'format-version': 2 }),
  );
  assert.equal(snapshotsById({}).size, 0);

  const first = snapshot(1);
  const second = snapshot(2, { 'parent-snapshot-id': 1n });
  const snapshots = new Map([[1n, first], [2n, second]]);
  assert.equal(writeBranchSnapshot({
    'format-version': 2,
    'current-snapshot-id': 2n,
    snapshots: [first, second],
    refs: { audit: { 'snapshot-id': 1n, type: 'branch' } },
  }, 'audit'), first);
  assert.throws(() => writeBranchSnapshot({
    'format-version': 2,
    'current-snapshot-id': 2n,
    snapshots: [first, second],
  }, 'missing'), /Unknown branch missing/);
  assert.throws(() => writeBranchSnapshot({
    'format-version': 1,
    'current-snapshot-id': 2n,
    snapshots: [first, second],
  }, 'audit'), /require Iceberg v2/);

  assert.deepEqual([...snapshotAncestors(undefined, snapshots)], []);
  assert.deepEqual([...snapshotAncestors(second, snapshots)], [second, first]);
  assert.equal(isSnapshotAncestor(second, snapshots, 1n), true);
  assert.equal(isSnapshotAncestor(second, snapshots, 3n), false);
  const cycle = snapshot(3, { 'parent-snapshot-id': 3n });
  assert.throws(
    () => [...snapshotAncestors(cycle, new Map([[3n, cycle]]))],
    /Cycle in snapshot ancestry/,
  );
});
