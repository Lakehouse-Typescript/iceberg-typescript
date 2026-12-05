import { isArray, isRecord } from '../schema/values.js';

export function frozenSnapshot<T extends object>(
  value: T,
): T {
  return freezeSnapshot(structuredClone(value));
}

/** Freezes metadata whose ownership has already moved to the table. */
export function freezeOwnedSnapshot<T extends object>(value: T): T {
  return freezeSnapshot(value);
}

function freezeSnapshot<T extends object>(snapshot: T): T {
  const visited = new WeakSet<object>();
  const pending: object[] = [snapshot];
  while (pending.length) {
    const item = pending.pop();
    if (!item || visited.has(item)) {
      continue;
    }
    visited.add(item);
    const array = isArray(item);
    const prototype: unknown = Object.getPrototypeOf(item);
    if (
      ArrayBuffer.isView(item) || item instanceof ArrayBuffer ||
      item instanceof Map || item instanceof Set ||
      (!array && prototype !== Object.prototype && prototype !== null)
    ) {
      throw new TypeError(
        'Metadata snapshots must contain only JSON-compatible values',
      );
    }
    let children: readonly unknown[];
    if (array) {
      children = item;
    } else if (isRecord(item)) {
      children = Object.values(item);
    } else {
      children = [];
    }
    for (const child of children) {
      if (child && typeof child === 'object') {
        pending.push(child);
      }
    }
    Object.freeze(item);
  }
  return snapshot;
}
