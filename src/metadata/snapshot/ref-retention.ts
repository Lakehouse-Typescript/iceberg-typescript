import { IcebergError } from '../../errors.js';
import { asLong, INT_MAX, integer } from '../schema/values.js';
import type { LongLike, SnapshotReference } from '../types.js';

export interface RefRetentionOptions {
  maxRefAgeMs?: LongLike;
  maxSnapshotAgeMs?: LongLike;
  minSnapshotsToKeep?: number;
}

export function positiveRetentionAge(value: unknown, name: string): bigint {
  const age = asLong(value, name);
  if (age <= 0n) {
    throw new IcebergError('INVALID_ARGUMENT', `${name} must be positive`);
  }
  return age;
}

export function minimumSnapshotCount(value: unknown): number {
  const count = integer(value, 'min-snapshots-to-keep');
  if (count < 1 || count > INT_MAX) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'min-snapshots-to-keep must be a positive int',
    );
  }
  return count;
}

export function validateRetention(
  type: SnapshotReference['type'],
  options: Partial<Record<keyof RefRetentionOptions, unknown>>,
): Partial<SnapshotReference> {
  const result: Partial<SnapshotReference> = {};
  if (options.maxRefAgeMs !== undefined) {
    result['max-ref-age-ms'] = positiveRetentionAge(
      options.maxRefAgeMs, 'max-ref-age-ms',
    );
  }
  if (
    type === 'tag' &&
    (options.maxSnapshotAgeMs !== undefined ||
      options.minSnapshotsToKeep !== undefined)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Snapshot history retention applies only to branches',
    );
  }
  if (options.maxSnapshotAgeMs !== undefined) {
    result['max-snapshot-age-ms'] = positiveRetentionAge(
      options.maxSnapshotAgeMs, 'max-snapshot-age-ms',
    );
  }
  if (options.minSnapshotsToKeep !== undefined) {
    result['min-snapshots-to-keep'] = minimumSnapshotCount(
      options.minSnapshotsToKeep,
    );
  }
  return result;
}
