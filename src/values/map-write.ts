import { IcebergError } from '../errors.js';
import { jsonDefault } from '../metadata/schema/field-values.js';
import type { IcebergType } from '../metadata/types.js';
import { isArray, isRecord, object } from '../metadata/schema/values.js';
import { equalKey } from './equality-key.js';
import { mapEntries, mapValue, type MapEntry } from './map.js';
import { primitiveValue } from './primitive.js';

function inputEntries(value: unknown, keyType: IcebergType) {
  return mapEntries(value) ??
    (keyType === 'string' && isRecord(value) ? Object.entries(value) :
      undefined);
}

function uniqueKey(
  type: IcebergType,
  value: unknown,
  seen: Set<string>,
): unknown {
  const key = storedKey(type, value);
  const identity = equalKey([key]);
  if (seen.has(identity)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Duplicate map key');
  }
  seen.add(identity);
  return key;
}

function storedKey(type: IcebergType, value: unknown): unknown {
  if (value == null) {
    return null;
  }
  if (typeof type === 'string') {
    if (type === 'variant' || type === 'file') {
      return value;
    }
    const key = primitiveValue(type, value);
    return (type === 'int' || type === 'date') && key === 0 ? 0 : key;
  }
  switch (type.type) {
    case 'struct': {
      const row = object(value, 'map key struct');
      return type.fields.map((field) =>
        storedKey(
          field.type,
          Object.hasOwn(row, field.name) ? row[field.name] :
            jsonDefault(field.type, field['write-default'], 'write-default'),
        ),
      );
    }
    case 'list':
      if (!isArray(value)) {
        throw new IcebergError('INVALID_ARGUMENT', 'Expected a map key list');
      }
      return Array.from(value, (item) => storedKey(type.element, item));
    case 'map': {
      const entries = inputEntries(value, type.key);
      if (!entries) {
        throw new IcebergError('INVALID_ARGUMENT', 'Expected a map key map');
      }
      const seen = new Set<string>();
      const canonical: MapEntry[] = [];
      for (const [key, item] of entries) {
        canonical.push([
          uniqueKey(type.key, key, seen), storedKey(type.value, item),
        ]);
      }
      return mapValue(canonical);
    }
  }
}

export function mapWriteEntries(value: unknown, keyType: IcebergType) {
  const entries = inputEntries(value, keyType);
  if (entries) {
    checkMapKeys(entries, keyType);
  }
  return entries;
}

export function checkMapKeys(
  entries: Iterable<MapEntry, unknown, unknown>,
  keyType: IcebergType,
): void {
  const seen = new Set<string>();
  for (const [key] of entries) {
    uniqueKey(keyType, key, seen);
  }
}
