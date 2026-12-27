import { clonePredicate } from '../../predicate/clone.js';
import type { Predicate } from '../../predicate/index.js';
import type { PositionDeleteOptions } from '../delete/types.js';
import type { ReplacePartitionsOptions } from '../types.js';
import type { RowWriteOperation } from './plan.js';
import { snapshotSchemaGuard } from '../guards.js';
import type { MergeOptions } from '../merge/index.js';
import type { RowUpdate } from '../update.js';

// Planning and conflict checks must see the same inputs, even after a retry.
export function snapshotUpdate(where: Predicate, update: RowUpdate) {
  return {
    filter: clonePredicate(where),
    change: typeof update === 'function' ? update : structuredClone(update),
  };
}

export function snapshotMergeOptions<T extends MergeOptions>(options: T): T {
  const settings = snapshotSchemaGuard(options);
  if (settings.targetFilter) {
    settings.targetFilter = clonePredicate(settings.targetFilter);
  }
  if (settings.keys) {
    settings.keys = structuredClone(settings.keys);
  }
  const { nullKeysMatch } = settings;
  if (nullKeysMatch !== undefined && typeof nullKeysMatch !== 'boolean') {
    settings.nullKeysMatch = [...nullKeysMatch];
  }
  return settings;
}

export function snapshotDeleteOptions<T extends PositionDeleteOptions>(
  options: T,
): T {
  const settings = { ...options };
  if (settings.payloadColumns) {
    settings.payloadColumns = structuredClone(settings.payloadColumns);
  }
  return settings;
}

export function snapshotRowWriteOptions<T extends ReplacePartitionsOptions>(
  options: T,
): T {
  const settings = snapshotSchemaGuard(options);
  const filter = settings.overwriteByRowFilter;
  if (filter && filter !== true) {
    settings.overwriteByRowFilter = clonePredicate(filter);
  }
  return settings;
}

export function shouldCommitEmpty(
  operation: RowWriteOperation,
  options: ReplacePartitionsOptions,
): boolean {
  return operation === 'append'
    ? options.commitEmpty === true
    : !!options.overwriteByRowFilter;
}
