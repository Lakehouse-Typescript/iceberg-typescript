import { isRecord } from '../metadata/schema/values.js';
import { isOrderedMap, type MapEntry } from './map.js';

export function equalKey(values: unknown[]): string {
  const normal = (value: unknown): unknown => {
    if (typeof value === 'bigint') {
      return ['long', String(value)];
    }
    if (value instanceof Uint8Array) {
      return ['bytes', Buffer.from(value).toString('base64')];
    }
    if (typeof value === 'number') {
      if (Number.isNaN(value)) {
        return ['number', 'NaN'];
      }
      if (Object.is(value, -0)) {
        return ['number', '-0'];
      }
      if (!Number.isFinite(value)) {
        return ['number', String(value)];
      }
    }
    if (value instanceof Map || isOrderedMap(value)) {
      const entries: ReadonlyMap<unknown, unknown> | MapEntry[] = value;
      return [
        'map',
        [...entries]
          .map(([key, item]) => [normal(key), normal(item)])
          .sort((a, b) => {
            const left = JSON.stringify(a[0]);
            const right = JSON.stringify(b[0]);
            if (left < right) {
              return -1;
            }
            if (left > right) {
              return 1;
            }
            return 0;
          }),
      ];
    }
    if (Array.isArray(value)) {
      return value.map(normal);
    }
    if (isRecord(value)) {
      return [
        'struct',
        Object.entries(value)
          .sort(([a], [b]) => {
            if (a < b) {
              return -1;
            }
            if (a > b) {
              return 1;
            }
            return 0;
          })
          .map(([key, item]) => [key, normal(item)]),
      ];
    }
    return value;
  };
  return JSON.stringify(values.map(normal));
}

