import { mainBranch } from '../metadata/schema/values.js';
import type { Snapshot, TableMetadata } from '../metadata/index.js';
import { snapshotRef } from '../table/snapshot-refs.js';
import { IcebergError } from '../errors.js';
import { asLong, snapshotAncestors, selectSnapshot }
  from '../metadata/index.js';
import type {
  MetadataHistoryRow,
  MetadataLogRow,
  MetadataRefRow,
  MetadataRow,
  MetadataSnapshotRow,
} from './types.js';
import { microsecondsPerMillisecond } from '../units/time.js';

export function micros(milliseconds: number | bigint): bigint {
  return BigInt(milliseconds) * microsecondsPerMillisecond;
}

export function* tableRows(
  table: TableMetadata,
  location: string | undefined,
  type: 'snapshots' | 'history' | 'refs' | 'metadata_log_entries',
): Iterable<MetadataRow, unknown, unknown> {
  const snapshots = table.snapshots ?? [];
  const log = table['snapshot-log'] ?? [];
  if (type === 'snapshots') {
    yield* snapshotRows(snapshots);
    return;
  }
  if (type === 'refs') {
    yield* referenceRows(table);
    return;
  }
  const byId = new Map(
    snapshots.map((snapshot) => [snapshot['snapshot-id'], snapshot]),
  );
  if (type === 'history') {
    yield* historyRows(table, log, byId);
    return;
  }
  yield* metadataLogRows(table, location, log, byId);
}

type SnapshotLog = NonNullable<TableMetadata['snapshot-log']>;

function* snapshotRows(
  snapshots: readonly Snapshot[],
): Generator<MetadataSnapshotRow, void, unknown> {
  for (const snapshot of snapshots) {
    const { operation, ...summary } = snapshot.summary ?? {};
    yield {
      committed_at: micros(snapshot['timestamp-ms']),
      snapshot_id: snapshot['snapshot-id'],
      parent_id: snapshot['parent-snapshot-id'] ?? null,
      operation: operation ?? null,
      manifest_list: snapshot['manifest-list'] ?? null,
      summary: snapshot.summary ? summary : null,
      ...(snapshot['root-manifest'] !== undefined && {
        root_manifest: snapshot['root-manifest'],
      }),
    };
  }
}

function* referenceRows(
  table: TableMetadata,
): Generator<MetadataRefRow, void, unknown> {
  const names = new Set(Object.keys(table.refs ?? {}));
  if (snapshotRef(table, mainBranch)) {
    names.add(mainBranch);
  }
  for (const name of names) {
    const ref = snapshotRef(table, name);
    if (!ref) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing snapshot ref ${name}`,
      );
    }
    yield {
      name,
      type: ref.type === 'branch' ? 'BRANCH' : 'TAG',
      snapshot_id: ref['snapshot-id'],
      max_reference_age_in_ms:
        ref['max-ref-age-ms'] === undefined
          ? null
          : asLong(ref['max-ref-age-ms'], 'max-ref-age-ms'),
      min_snapshots_to_keep: ref['min-snapshots-to-keep'] ?? null,
      max_snapshot_age_in_ms:
        ref['max-snapshot-age-ms'] === undefined
          ? null
          : asLong(ref['max-snapshot-age-ms'], 'max-snapshot-age-ms'),
    };
  }
}

function* historyRows(
  table: TableMetadata,
  log: readonly SnapshotLog[number][],
  byId: ReadonlyMap<bigint, Snapshot>,
): Generator<MetadataHistoryRow, void, unknown> {
  const ancestors = new Set(
    Array.from(
      snapshotAncestors(selectSnapshot(table), byId),
      (snapshot) => snapshot['snapshot-id'],
    ),
  );
  for (const entry of log) {
    const id = entry['snapshot-id'];
    yield {
      made_current_at: micros(entry['timestamp-ms']),
      snapshot_id: id,
      parent_id: byId.get(id)?.['parent-snapshot-id'] ?? null,
      is_current_ancestor: ancestors.has(id),
    };
  }
}

function* metadataLogRows(
  table: TableMetadata,
  location: string | undefined,
  log: readonly SnapshotLog[number][],
  byId: ReadonlyMap<bigint, Snapshot>,
): Generator<MetadataLogRow, void, unknown> {
  const metadataLog = [...(table['metadata-log'] ?? [])];
  if (location !== undefined) {
    metadataLog.push({
      'timestamp-ms': table['last-updated-ms'],
      'metadata-file': location,
    });
  }
  for (const entry of metadataLog) {
    const timestamp = entry['timestamp-ms'];
    const id = log.findLast((item) => item['timestamp-ms'] <= timestamp)?.[
      'snapshot-id'
    ];
    const snapshot = id === undefined ? undefined : byId.get(id);
    yield {
      timestamp: micros(timestamp),
      file: entry['metadata-file'],
      latest_snapshot_id: id ?? null,
      latest_schema_id: snapshot?.['schema-id'] ?? null,
      latest_sequence_number: snapshot
        ? (snapshot['sequence-number'] ?? 0n)
        : null,
    };
  }
}
