import type { Row } from '../../rows/index.js';
import { types } from 'node:util';
import { isArray, isRecord } from '../../metadata/index.js';
import type { Rows } from '../types.js';

const arrayIterator = Array.prototype[Symbol.iterator];

export function isStandardRowArray(
  rows: Rows,
): rows is object[] {
  return (
    Array.isArray(rows) &&
    !types.isProxy(rows) &&
    Object.getPrototypeOf(rows) === Array.prototype &&
    !(Symbol.asyncIterator in rows) &&
    !Object.hasOwn(rows, Symbol.iterator) &&
    Array.prototype[Symbol.iterator] === arrayIterator
  );
}

export function isImmediateRow(row: unknown): row is Row {
  if (
    row === null ||
    typeof row !== 'object' ||
    types.isProxy(row) ||
    Array.isArray(row)
  ) {
    return false;
  }
  const prototype: unknown = Object.getPrototypeOf(row);
  return (
    (prototype === Object.prototype || prototype === null) && !('then' in row)
  );
}

export interface ArrayWriteRun {
  next: number;
  full: boolean;
  stopped: boolean;
  immediate: boolean;
  source: object | undefined;
}

export function estimatedInputBytes(
  value: unknown,
  seen: WeakSet<object>,
): number {
  if (typeof value === 'string') {
    return value.length * 2;
  }
  if (value === null || typeof value !== 'object' || seen.has(value)) {
    return 8;
  }
  if (ArrayBuffer.isView(value) || value instanceof ArrayBuffer) {
    return value.byteLength;
  }
  seen.add(value);
  let bytes = 32;
  if (value instanceof Map) {
    const entries: ReadonlyMap<unknown, unknown> = value;
    for (const [key, item] of entries) {
      bytes += estimatedInputBytes(key, seen) + estimatedInputBytes(item, seen);
    }
  } else if (isArray(value) || isRecord(value)) {
    for (const item of isArray(value) ? value : Object.values(value)) {
      bytes += estimatedInputBytes(item, seen);
    }
  }
  return bytes;
}
