import {
  mainBranch,
  array,
  asLong,
  checkOptionalProperties,
  integer,
  metadataArray,
  metadataId,
  metadataTimestamp,
  normalizeLongs,
  object,
  optionalMetadataValue,
  string,
} from '../schema/values.js';
import { IcebergError, invalidMetadata } from '../../errors.js';
import { validateRetention } from './ref-retention.js';
import { checkSnapshotEncryption } from './encryption.js';
import type {
  DeepReadonly, FormatVersion, LongLike, Snapshot, SnapshotReference,
  TableMetadata,
} from '../types.js';

const snapshotLogClockSkewToleranceMs = 60_000n;

export function validateSnapshotOperation(
  operation: unknown,
  id: bigint,
  code: 'INVALID_METADATA' | 'INVALID_ARGUMENT' = 'INVALID_METADATA',
): void {
  if (
    operation !== 'append' && operation !== 'replace' &&
    operation !== 'overwrite' && operation !== 'delete'
  ) {
    throw new IcebergError(
      code, `Invalid operation for snapshot ${id}: ${String(operation)}`,
    );
  }
}

export function checkSnapshots(
  table: Record<string, unknown>,
  version: FormatVersion,
): Set<bigint> {
  const snapshotIds = new Set<bigint>();
  const parents = new Map<bigint, bigint>();
  const sequences = version >= 2 ? new Map<bigint, bigint>() : undefined;
  const assignedSequences = sequences && new Set<bigint>();
  const timestamps = version === 4 ? new Map<bigint, LongLike>() : undefined;
  const v4Snapshots: bigint[] = [];
  const lastSequenceNumber = table['last-sequence-number'];
  const nextRowId = table['next-row-id'];
  for (const item of metadataArray(table, 'snapshots')) {
    const snapshot = object(item, 'snapshot');
    if (version === 1) {
      delete snapshot['sequence-number'];
    }
    normalizeLongs(snapshot, [
      'snapshot-id',
      'parent-snapshot-id',
      'sequence-number',
      'first-row-id',
      'added-rows',
      'root-size-in-bytes',
    ]);
    const id = asLong(snapshot['snapshot-id'], 'snapshot-id');
    if (snapshotIds.has(id)) {
      invalidMetadata(`Duplicate snapshot ID ${id}`);
    }
    snapshotIds.add(id);
    const parent = snapshot['parent-snapshot-id'];
    if (typeof parent === 'bigint') {
      parents.set(id, parent);
    }
    checkSnapshotAllocation(snapshot, id, lastSequenceNumber, nextRowId);
    const timestamp = metadataTimestamp(
      snapshot['timestamp-ms'],
      'snapshot timestamp-ms',
    );
    snapshot['timestamp-ms'] = timestamp;
    timestamps?.set(id, timestamp);
    if (checkSnapshotManifests(snapshot, id, version)) {
      v4Snapshots.push(id);
    } else if (version >= 2) {
      snapshot['sequence-number'] ??= 0n;
    }
    const sequence = snapshot['sequence-number'];
    if (sequences && typeof sequence === 'bigint') {
      if (
        sequence > 0n && snapshot['parent-snapshot-id'] !== undefined &&
        assignedSequences?.has(sequence)
      ) {
        invalidMetadata(`Duplicate snapshot sequence-number ${sequence}`);
      }
      if (sequence > 0n) {
        assignedSequences?.add(sequence);
      }
      sequences.set(id, sequence);
    }
    const schemaId = optionalMetadataValue(snapshot, 'schema-id');
    if (schemaId !== undefined) {
      const parseId = version >= 2 ? metadataId : integer;
      parseId(schemaId, 'snapshot schema-id');
    }
    checkSnapshotEncryption(snapshot, id);
    checkOptionalProperties(snapshot, 'summary');
  }
  if (timestamps) {
    checkSnapshotTimestamps(v4Snapshots, timestamps, parents);
  }
  checkSnapshotAncestry(parents, sequences);
  return snapshotIds;
}

function checkSnapshotAllocation(
  snapshot: Record<string, unknown>,
  id: bigint,
  lastSequenceNumber: unknown,
  nextRowId: unknown,
): void {
  const sequence = snapshot['sequence-number'];
  if (
    typeof sequence === 'bigint' &&
    (sequence < 0n ||
      (typeof lastSequenceNumber === 'bigint' && sequence > lastSequenceNumber))
  ) {
    invalidMetadata(
      `Invalid sequence-number for snapshot ${
        id} given last-sequence-number ${String(lastSequenceNumber)}`,
    );
  }
  const firstRowId = snapshot['first-row-id'];
  const added = snapshot['added-rows'];
  if ((typeof firstRowId === 'bigint') !== (typeof added === 'bigint')) {
    invalidMetadata(
      `Snapshot ${id} must have both first-row-id and added-rows or neither`,
    );
  }
  // Added rows can overestimate allocation. The first assigned ID is a lower
  // bound.
  if (
    typeof firstRowId === 'bigint' &&
    (firstRowId < 0n ||
      (typeof nextRowId === 'bigint' && firstRowId > nextRowId))
  ) {
    invalidMetadata(
      `Invalid first-row-id for snapshot ${id} given next-row-id ${String(
        nextRowId)}`,
    );
  }
  if (typeof added === 'bigint' && added < 0n) {
    invalidMetadata(`Invalid negative added-rows for snapshot ${id}`);
  }
}

function checkSnapshotManifests(
  snapshot: Record<string, unknown>,
  id: bigint,
  version: FormatVersion,
): boolean {
  const rootManifestLocation = optionalMetadataValue(snapshot, 'root-manifest');
  const manifestListLocation = optionalMetadataValue(snapshot, 'manifest-list');
  const manifests = optionalMetadataValue(snapshot, 'manifests');
  if (
    rootManifestLocation === undefined &&
    snapshot['root-size-in-bytes'] !== undefined
  ) {
    invalidMetadata(
      `Snapshot ${id} has root-size-in-bytes without root-manifest`,
    );
  }
  if (rootManifestLocation !== undefined) {
    if (
      version !== 4 ||
      manifestListLocation !== undefined ||
      manifests !== undefined ||
      !string(rootManifestLocation, 'root-manifest')
    ) {
      invalidMetadata(`Invalid root-manifest for snapshot ${id}`);
    }
    asLong(snapshot['sequence-number'], 'snapshot sequence-number');
    asLong(snapshot['first-row-id'], 'snapshot first-row-id');
    asLong(snapshot['added-rows'], 'snapshot added-rows');
    const rootSize = asLong(
      snapshot['root-size-in-bytes'],
      'snapshot root-size-in-bytes',
    );
    if (rootSize < 0n) {
      invalidMetadata(`Invalid negative root-size-in-bytes for snapshot ${id}`);
    }
    const { operation } = object(snapshot.summary, 'snapshot summary');
    validateSnapshotOperation(operation, id);
    return true;
  }
  if (manifestListLocation !== undefined) {
    if (
      !string(manifestListLocation, 'manifest-list') || manifests !== undefined
    ) {
      invalidMetadata(`Invalid manifest-list for snapshot ${id}`);
    }
    return false;
  }
  const sequence = snapshot['sequence-number'];
  if (version >= 2 && typeof sequence === 'bigint' && sequence > 0n) {
    invalidMetadata(`Snapshot ${id} requires a manifest-list`);
  }
  for (const item of array(manifests, 'manifests')) {
    string(item, 'manifest path');
  }
  return false;
}

function checkSnapshotTimestamps(
  v4Snapshots: readonly bigint[],
  timestamps: ReadonlyMap<bigint, LongLike>,
  parents: ReadonlyMap<bigint, bigint>,
): void {
  for (const id of v4Snapshots) {
    const parent = parents.get(id);
    const parentTime =
      parent === undefined ? undefined : timestamps.get(parent);
    if (
      parentTime !== undefined &&
      (timestamps.get(id) ?? -Infinity) <= parentTime
    ) {
      invalidMetadata(
        `Iceberg v4 snapshot ${
          id} timestamp must exceed its parent timestamp`,
      );
    }
  }
}

function checkSnapshotAncestry(
  parents: Map<bigint, bigint>,
  sequences: ReadonlyMap<bigint, bigint> | undefined,
): void {
  const path = new Set<bigint>();
  let invalidSequence: bigint | undefined;
  for (const start of parents.keys()) {
    let id = start;
    for (;;) {
      if (path.has(id)) {
        invalidMetadata(`Cycle in snapshot ancestry at snapshot ${id}`);
      }
      const parent = parents.get(id);
      // An expired parent or a previously checked chain ends this walk.
      if (parent === undefined) {
        break;
      }
      const parentSequence = sequences?.get(parent);
      const sequence = sequences?.get(id);
      if (
        parentSequence !== undefined && sequence !== undefined &&
        parentSequence > 0n && sequence <= parentSequence
      ) {
        invalidSequence ??= id;
      }
      path.add(id);
      parents.delete(id);
      id = parent;
    }
    path.clear();
  }
  if (invalidSequence !== undefined) {
    invalidMetadata(
      `Snapshot ${invalidSequence} requires a sequence-number above its parent`,
    );
  }
}

export function checkSnapshotLog(table: Record<string, unknown>): void {
  let previousTimestamp: bigint | undefined;
  for (const item of metadataArray(table, 'snapshot-log')) {
    const entry = object(item, 'snapshot log entry');
    entry['snapshot-id'] = asLong(
      entry['snapshot-id'],
      'snapshot log snapshot-id',
    );
    const timestamp = metadataTimestamp(
      entry['timestamp-ms'], 'snapshot log timestamp-ms',
    );
    const timestampMs = BigInt(timestamp);
    if (
      previousTimestamp !== undefined &&
      timestampMs < previousTimestamp - snapshotLogClockSkewToleranceMs
    ) {
      invalidMetadata('Snapshot log timestamps are out of order');
    }
    entry['timestamp-ms'] = timestamp;
    previousTimestamp = timestampMs;
  }
  const lastUpdated = BigInt(
    asLong(table['last-updated-ms'], 'last-updated-ms'),
  );
  if (
    previousTimestamp !== undefined &&
    lastUpdated < previousTimestamp - snapshotLogClockSkewToleranceMs
  ) {
    invalidMetadata('last-updated-ms is before the latest snapshot log entry');
  }
}

/**
 * Checks that refs and the current snapshot point to known snapshots, and that
 * main matches the current snapshot.
 */
export function checkRefs(
  table: Record<string, unknown>,
  snapshotIds: ReadonlySet<bigint>,
): void {
  const refs = object(optionalMetadataValue(table, 'refs') ?? {}, 'refs');
  for (const item of Object.values(refs)) {
    const ref = object(item, 'snapshot reference');
    const id = asLong(ref['snapshot-id'], 'ref snapshot-id');
    if (!snapshotIds.has(id)) {
      invalidMetadata(`Reference points to missing snapshot ${id}`);
    }
    ref['snapshot-id'] = id;
    if (ref.type !== 'branch' && ref.type !== 'tag') {
      invalidMetadata(`Invalid reference type ${ref.type}`);
    }
    const maxRefAgeMs = optionalMetadataValue(ref, 'max-ref-age-ms');
    Object.assign(ref, validateRetention(ref.type, {
      maxRefAgeMs,
      maxSnapshotAgeMs: optionalMetadataValue(ref, 'max-snapshot-age-ms'),
      minSnapshotsToKeep: optionalMetadataValue(ref, 'min-snapshots-to-keep'),
    }));
  }
  const current = table['current-snapshot-id'];
  if (
    typeof current === 'bigint' &&
    current !== -1n &&
    !snapshotIds.has(current)
  ) {
    invalidMetadata(`Missing current snapshot ${current}`);
  }
  if (Object.hasOwn(refs, mainBranch)) {
    const main = object(refs[mainBranch], 'main branch');
    if (main['snapshot-id'] !== current || main.type !== 'branch') {
      invalidMetadata('Main branch and current snapshot must agree');
    }
  }
}

export interface SnapshotSelection {
  snapshotId?: LongLike;
  ref?: string;
  asOf?: LongLike | Date;
}

export function storedSnapshotRef(
  metadata: TableMetadata,
  name: string,
): SnapshotReference | undefined;
export function storedSnapshotRef(
  metadata: DeepReadonly<TableMetadata>,
  name: string,
): DeepReadonly<SnapshotReference> | undefined;
export function storedSnapshotRef(
  metadata: TableMetadata | DeepReadonly<TableMetadata>,
  name: string,
): SnapshotReference | DeepReadonly<SnapshotReference> | undefined {
  const refs = metadata.refs;
  return refs && Object.hasOwn(refs, name) ? refs[name] : undefined;
}

export function assertSnapshotRefsWritable(metadata: TableMetadata): void {
  if (metadata['format-version'] === 1) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE', 'Snapshot reference changes require Iceberg v2',
    );
  }
}

export function writeBranchSnapshot(
  metadata: TableMetadata,
  branch: string,
): Snapshot | undefined {
  if (branch !== mainBranch) {
    assertSnapshotRefsWritable(metadata);
    if (storedSnapshotRef(metadata, branch)?.type !== 'branch') {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${branch}`);
    }
  }
  return selectSnapshot(metadata, { ref: branch });
}

export function matchesExpectedSnapshot(
  snapshot: Snapshot | undefined,
  expected: LongLike | null | undefined,
  label: string,
): boolean {
  return expected === undefined ||
    (expected === null ? null : asLong(expected, label)) ===
      (snapshot?.['snapshot-id'] ?? null);
}

export function selectSnapshot(
  metadata: TableMetadata,
  options: SnapshotSelection & { snapshotId: LongLike },
): Snapshot;
export function selectSnapshot(
  metadata: TableMetadata,
  options?: SnapshotSelection,
): Snapshot | undefined;
export function selectSnapshot(
  metadata: DeepReadonly<TableMetadata>,
  options: SnapshotSelection & { snapshotId: LongLike },
): DeepReadonly<Snapshot>;
export function selectSnapshot(
  metadata: DeepReadonly<TableMetadata>,
  options?: SnapshotSelection,
): DeepReadonly<Snapshot> | undefined;
export function selectSnapshot(
  metadata: TableMetadata | DeepReadonly<TableMetadata>,
  options: SnapshotSelection = {},
): Snapshot | DeepReadonly<Snapshot> | undefined {
  const { snapshotId, ref, asOf } = options;
  if (
    Number(snapshotId !== undefined) +
      Number(ref !== undefined) +
      Number(asOf !== undefined) >
    1
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Choose one of snapshotId, ref, or asOf',
    );
  }
  let id = metadata['current-snapshot-id'];
  if (snapshotId !== undefined) {
    id = asLong(snapshotId, 'snapshotId');
  }
  if (ref !== undefined && ref !== mainBranch) {
    id = storedSnapshotRef(metadata, ref)?.['snapshot-id'];
    if (id == null) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown snapshot ref ${ref}`);
    }
  }
  if (asOf !== undefined) {
    const time = asLong(
      asOf instanceof Date ? asOf.getTime() : asOf, 'asOf timestamp',
    );
    id = undefined;
    let selectedTimestamp: bigint | undefined;
    for (const entry of metadata['snapshot-log'] ?? []) {
      const timestamp = BigInt(entry['timestamp-ms']);
      if (timestamp <= time &&
          (selectedTimestamp === undefined || timestamp >= selectedTimestamp)) {
        id = entry['snapshot-id'];
        selectedTimestamp = timestamp;
      }
    }
    if (id == null) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `No snapshot at or before ${time}`,
      );
    }
  }
  if (snapshotId === undefined && (id == null || id === -1n)) {
    return;
  }
  const snapshot = metadata.snapshots?.find(
    (item) => item['snapshot-id'] === id,
  );
  if (!snapshot) {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown snapshot ${id}`);
  }
  return snapshot;
}

export function snapshotsById(
  metadata: Pick<TableMetadata, 'snapshots'>,
): Map<bigint, Snapshot>;

export function snapshotsById(
  metadata: DeepReadonly<Pick<TableMetadata, 'snapshots'>>,
): Map<bigint, DeepReadonly<Snapshot>>;
export function snapshotsById(
  metadata: Pick<TableMetadata, 'snapshots'> |
    DeepReadonly<Pick<TableMetadata, 'snapshots'>>,
): Map<bigint, Snapshot | DeepReadonly<Snapshot>> {
  return new Map(
    (metadata.snapshots ?? []).map((snapshot) => [
      snapshot['snapshot-id'], snapshot,
    ]),
  );
}

export function* snapshotAncestors(
  head: Snapshot | undefined,
  snapshots: ReadonlyMap<bigint, Snapshot>,
): Iterable<Snapshot, void, unknown> {
  let snapshot = head;
  const visited = new Set<bigint>();
  while (snapshot) {
    const id = snapshot['snapshot-id'];
    if (visited.has(id)) {
      invalidMetadata('Cycle in snapshot ancestry');
    }
    visited.add(id);
    yield snapshot;
    const parent: bigint | undefined = snapshot['parent-snapshot-id'];
    snapshot = parent === undefined ? undefined : snapshots.get(parent);
  }
}

export function isSnapshotAncestor(
  head: Snapshot | undefined,
  snapshots: ReadonlyMap<bigint, Snapshot>,
  id: bigint,
): boolean {
  for (const snapshot of snapshotAncestors(head, snapshots)) {
    if (snapshot['snapshot-id'] === id) {
      return true;
    }
  }
  return false;
}
