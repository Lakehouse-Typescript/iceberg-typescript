import { INT_MAX } from '../../../metadata/values.js';
import { IcebergError } from '../../../errors.js';
import { array, asLong, integer, object, string }
  from '../../../metadata/index.js';

export function positiveLong(value: unknown, label: string, min = 0n): bigint {
  const number = asLong(value, label);
  if (number < min) {
    throw new IcebergError('INVALID_RESPONSE', `Invalid ${label}`);
  }
  return number;
}

export function bytes(value: unknown, label: string): Uint8Array {
  const hex = string(value, label);
  if (!/^(?:[0-9a-f]{2})*$/i.test(hex)) {
    throw new IcebergError('INVALID_RESPONSE', `Invalid ${label} hex`);
  }
  return Buffer.from(hex, 'hex');
}

export function metric<T>(
  value: unknown,
  key: string,
  parse: (item: unknown, label: string) => T,
): Map<number, T> | null {
  if (value == null) {
    return null;
  }
  const map = object(value, key);
  const keys = array(map.keys, key + ' keys').map((item) =>
    integer(item, key + ' field ID'),
  );
  const values = array(map.values, key + ' values');
  if (keys.length !== values.length || new Set(keys).size !== keys.length) {
    throw new IcebergError('INVALID_RESPONSE', `Invalid ${key}`);
  }
  return new Map(keys.map((id, i) => [id, parse(values[i], key)]));
}

export function averageValueSizes(
  value: unknown,
): ReadonlyMap<number, number> | undefined {
  if (value == null) {
    return;
  }
  const sizes = new Map<number, number>();
  for (const [key, stats] of Object.entries(
    object(value, 'scan content stats'),
  )) {
    const id = Number(key);
    if (
      !Number.isInteger(id) ||
      id <= 0 ||
      id > INT_MAX ||
      String(id) !== key
    ) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Invalid scan content statistics field ID',
      );
    }
    const size = object(stats, 'scan field statistics')[
      'avg-value-size-in-bytes'
    ];
    if (size == null) {
      continue;
    }
    const bytes = integer(size, 'average scan value size');
    if (bytes < 0 || bytes > INT_MAX) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Invalid average scan value size',
      );
    }
    sizes.set(id, bytes);
  }
  return sizes.size ? sizes : undefined;
}
