import type { Row } from '../../rows/index.js';
import { withIcebergErrorCode } from '../../errors.js';
import { types } from 'node:util';
import { retainFileUri } from '../../values/file-value.js';
import {
  isRecord, nullPrototypeRecord, object,
} from '../../metadata/schema/values.js';

export function copyWriteRow(
  row: Row,
): Row {
  return object(copyWriteValue(row), 'row');
}

function copyScalar(value: unknown): unknown {
  return typeof value === 'function' || typeof value === 'symbol'
    ? structuredClone(value)
    : value;
}

export function copyWriteValue(
  value: unknown,
  copies?: Map<object, object>,
): unknown {
  if (value === null || typeof value !== 'object') {
    return copyScalar(value);
  }
  const prior = copies?.get(value);
  if (prior !== undefined) {
    return prior;
  }
  if (types.isProxy(value)) {
    return structuredClone(value);
  }

  if (types.isUint8Array(value)) {
    // A view may refer to a whole Parquet page or Buffer pool. Retain only the
    // row's bytes.
    const bytes = new Uint8Array(value);
    copies?.set(value, bytes);
    return bytes;
  }
  if (types.isMap(value)) {
    const map = new Map<unknown, unknown>();
    copies ??= new Map();
    copies.set(value, map);
    const entries: Iterable<[unknown, unknown], unknown, unknown> =
      Map.prototype.entries.call(value);
    for (const [key, entry] of entries) {
      map.set(copyWriteValue(key, copies), copyWriteValue(entry, copies));
    }
    return map;
  }

  const array = Array.isArray(value);
  const prototype: unknown = array ? null : Object.getPrototypeOf(value);
  if (prototype !== null && prototype !== Object.prototype) {
    const copy = structuredClone(value);
    copies?.set(value, copy);
    return copy;
  }
  // Start with an ordinary object shape before removing the prototype so
  // repeated row layouts can share property transitions.
  const copy: unknown[] | Row = array
    ? new Array<unknown>(value.length)
    : nullPrototypeRecord<unknown>();
  return copyWriteFields(value, copy, copies);
}

function copyWriteFields(
  value: object,
  copy: unknown[] | Row,
  copies?: Map<object, object>,
): unknown {
  copies?.set(value, copy);
  retainFileUri(value, copy);
  const record = isRecord(value) ? value : undefined;
  const target = isRecord(copy) ? copy : undefined;
  for (const key of Object.keys(value)) {
    if (!Object.hasOwn(value, key)) {
      continue;
    }
    const child: unknown = record ? record[key] : Reflect.get(value, key);
    const entry =
      child === null || typeof child !== 'object'
        ? copyScalar(child)
        : copyWriteValue(child, (copies ??= new Map([[value, copy]])));
    if (target) {
      target[key] = entry;
    } else if (key === '__proto__') {
      Object.defineProperty(copy, key, {
        value: entry,
        enumerable: true,
        writable: true,
        configurable: true,
      });
    } else if (!Reflect.set(copy, key, entry)) {
      throw withIcebergErrorCode(
        new TypeError(`Cannot copy array property ${key}`),
        'INVALID_ARGUMENT',
      );
    }
  }
  return copy;
}
