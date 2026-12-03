import { mainBranch, asLong, LONG_MAX } from '../../metadata/schema/values.js';
import { IcebergError } from '../../errors.js';
import { minimumSnapshotCount, positiveRetentionAge }
  from '../../metadata/snapshot/ref-retention.js';
import {
  selectSnapshot, snapshotsById,
} from '../../metadata/snapshot/index.js';
import type {
  DeepReadonly,
  LongLike,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import { millisecondsPerDayBigInt } from '../../units/time.js';

export interface SnapshotExpirationOptions {
  olderThan?: LongLike | Date;
  retainLast?: number;
  now?: LongLike | Date;
}
export interface SnapshotExpirationPlan {
  snapshotIds: bigint[];
  refNames: string[];
}
export type {
  RefRetentionOptions,
} from '../../metadata/snapshot/ref-retention.js';

const DEFAULT_SNAPSHOT_AGE = 5n * millisecondsPerDayBigInt;

function ageProperty(
  metadata: DeepReadonly<TableMetadata>,
  name: string,
  defaultValue: bigint,
): bigint {
  const value = metadata.properties?.[name];
  if (value === undefined) {
    return defaultValue;
  }
  if (!/^\d+$/.test(value)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid property ${name}=${value}`,
    );
  }
  return positiveRetentionAge(BigInt(value), name);
}

function timestamp(value: LongLike | Date, label: string): bigint {
  return asLong(value instanceof Date ? value.getTime() : value, label);
}

export function planSnapshotExpiration(
  metadata: DeepReadonly<TableMetadata>,
  options: SnapshotExpirationOptions = {},
): SnapshotExpirationPlan {
  const now = timestamp(options.now ?? Date.now(), 'expiration time');
  const defaultCutoff =
    options.olderThan === undefined
      ? now -
        ageProperty(
          metadata,
          'history.expire.max-snapshot-age-ms',
          DEFAULT_SNAPSHOT_AGE,
        )
      : timestamp(options.olderThan, 'expire snapshots older than');
  const defaultRefAge = ageProperty(
    metadata,
    'history.expire.max-ref-age-ms',
    LONG_MAX,
  );
  const defaultMin = minimumSnapshotCount(
    options.retainLast ??
      Number(
        metadata.properties?.['history.expire.min-snapshots-to-keep'] ?? 1,
      ),
  );
  const snapshots = snapshotsById(metadata);
  const refs = new Map(Object.entries(metadata.refs ?? {}));
  const current = selectSnapshot(metadata);
  if (current && !refs.has(mainBranch)) {
    refs.set(mainBranch, {
      type: 'branch', 'snapshot-id': current['snapshot-id'],
    });
  }

  const kept = new Set<bigint>();
  const attached = new Set<bigint>();
  const refNames: string[] = [];
  for (const [name, ref] of refs) {
    const head = snapshots.get(ref['snapshot-id']);
    if (!head) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Reference ${name} points to missing snapshot ${ref['snapshot-id']}`,
      );
    }
    const maxAge =
      ref['max-ref-age-ms'] === undefined
        ? defaultRefAge
        : positiveRetentionAge(ref['max-ref-age-ms'], 'max-ref-age-ms');
    if (
      name !== mainBranch && now - BigInt(head['timestamp-ms']) > maxAge
    ) {
      refNames.push(name);
      continue;
    }
    kept.add(head['snapshot-id']);
    if (ref.type === 'tag') {
      attached.add(head['snapshot-id']);
      continue;
    }
    const limit =
      ref['min-snapshots-to-keep'] === undefined
        ? defaultMin
        : minimumSnapshotCount(ref['min-snapshots-to-keep']);
    const cutoff =
      ref['max-snapshot-age-ms'] === undefined
        ? defaultCutoff
        : now - positiveRetentionAge(
            ref['max-snapshot-age-ms'], 'max-snapshot-age-ms',
          );
    let depth = 0;
    let retaining = true;
    let snapshot: DeepReadonly<Snapshot> | undefined = head;
    const visited = new Set<bigint>();
    while (snapshot) {
      const id = snapshot['snapshot-id'];
      if (visited.has(id)) {
        throw new IcebergError(
          'INVALID_METADATA',
          'Cycle in snapshot ancestry',
        );
      }
      visited.add(id);
      attached.add(id);
      retaining &&= depth < limit || BigInt(snapshot['timestamp-ms']) >= cutoff;
      if (retaining) {
        kept.add(id);
      }
      const parent: bigint | undefined = snapshot['parent-snapshot-id'];
      snapshot = parent === undefined ? undefined : snapshots.get(parent);
      depth++;
    }
  }
  // A staged or rolled-back snapshot needs the same grace period as other
  // recent snapshots.
  const snapshotIds = [...snapshots.values()]
    .filter((snapshot) => {
      const id = snapshot['snapshot-id'];
      return (
        !kept.has(id) &&
        (attached.has(id) || BigInt(snapshot['timestamp-ms']) < defaultCutoff)
      );
    })
    .map((snapshot) => snapshot['snapshot-id']);
  return { snapshotIds, refNames };
}
