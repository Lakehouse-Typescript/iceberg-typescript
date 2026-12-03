import { isArray } from '../metadata/schema/values.js';

export type MapEntry<Key = unknown, Value = unknown> =
  readonly [key: Key, value: Value];
export type MapValue<Key = unknown, Value = unknown> =
  Map<Key, Value> | MapEntry<Key, Value>[];

const orderedMaps = new WeakSet<unknown[]>();

/** Keeps negative zero distinct from positive zero, as in Iceberg Java. */
export function mapValue<Key, Value>(
  entries: MapEntry<Key, Value>[],
): MapValue<Key, Value> {
  if (entries.some(([key]) => Object.is(key, -0))) {
    orderedMaps.add(entries);
    return entries;
  }
  return new Map(entries);
}

export function isOrderedMap(value: unknown): value is MapEntry[] {
  return isArray(value) && orderedMaps.has(value);
}

function isPairList(value: unknown[]): value is MapEntry[] {
  for (const pair of value) {
    if (!isArray(pair) || pair.length !== 2 || !(0 in pair && 1 in pair)) {
      return false;
    }
  }
  return true;
}

export function mapEntries(value: unknown): MapValue | undefined {
  if (value instanceof Map) {
    return value;
  }
  if (isArray(value) && isPairList(value)) {
    return value;
  }
}
