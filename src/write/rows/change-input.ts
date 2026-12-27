import { clonePredicate } from '../../predicate/clone.js';
import type { Predicate } from '../../predicate/index.js';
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
  const settings = { ...options };
  if (settings.targetFilter) {
    settings.targetFilter = clonePredicate(settings.targetFilter);
  }
  if (settings.keys) {
    settings.keys = structuredClone(settings.keys);
  }
  if (Array.isArray(settings.nullKeysMatch)) {
    settings.nullKeysMatch = [...settings.nullKeysMatch];
  }
  return settings;
}
