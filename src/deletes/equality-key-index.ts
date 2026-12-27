import { requiredValue } from '../required-value.js';
import { IcebergError } from '../errors.js';
import type { IcebergType, Primitive } from '../metadata/index.js';
import { fixedSize } from '../metadata/index.js';
import { hasBounds } from '../metrics/bounds-values.js';
import { Int32KeySet } from './int32-key-set.js';
import { equalKey } from '../values/equality-key.js';

export { equalKey } from '../values/equality-key.js';

type ReadKey<T> = (source: T) => unknown;
export type ScalarKey = string | number | bigint | boolean | null | symbol;
type Suffixes = ScalarKey | ScalarKey[] | Set<ScalarKey>;
const negativeZero = Symbol('negative zero');
type ReserveKeyBytes = (bytes: number) => void;
const keyEntryBytes = 96;

function stringKeyBytes(key: ScalarKey): number {
  return typeof key === 'string' ? 2 * key.length : 0;
}

function hasSuffix(bucket: Suffixes | undefined, suffix: ScalarKey): boolean {
  if (bucket instanceof Set) {
    return bucket.has(suffix);
  }
  if (Array.isArray(bucket)) {
    return bucket.includes(suffix);
  }
  return Object.is(bucket, suffix);
}

export interface EqualityKeyIndex {
  int32Members?(): Pick<ReadonlySet<number | bigint>, 'has'>;
  bind<T>(read: readonly ReadKey<T>[], reserve?: ReserveKeyBytes): {
    add(source: T): void;
    has(source: T): boolean;
  };
}

export function scalarReader<T>(
  type: Primitive,
  read: ReadKey<T>,
): (source: T) => ScalarKey {
  if (type === 'binary' || fixedSize(type)) {
    return (source) => {
      const bytes = read(source);
      if (bytes === null) {
        return null;
      }
      if (!(bytes instanceof Uint8Array)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Expected bytes for ${type} equality key`,
        );
      }
      return Buffer.from(
        bytes.buffer,
        bytes.byteOffset,
        bytes.byteLength,
      ).toString('base64');
    };
  }
  if (
    type === 'int' ||
    type === 'date' ||
    type === 'float' ||
    type === 'double'
  ) {
    return (source) => {
      const value = read(source);
      if (value !== null && typeof value !== 'number') {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Expected number for ${type} equality key`,
        );
      }
      return Object.is(value, -0) ? negativeZero : value;
    };
  }
  return (source) => {
    const value = read(source);
    if (
      value === null ||
      typeof value === 'string' ||
      typeof value === 'bigint' ||
      typeof value === 'boolean'
    ) {
      return value;
    }
    throw new IcebergError('CORRUPT_DATA', `Invalid ${type} equality key`);
  };
}

function tupleReader<T>(
  read: readonly ((source: T) => ScalarKey)[],
): (source: T) => string {
  return (source) => {
    let key = '';
    for (const get of read) {
      const value = get(source);
      if (value === null) {
        key += '!';
      } else {
        const text = value === negativeZero ? '-0' : String(value);
        // Each field has a fixed type. A length prefix separates arbitrary text
        // and bytes.
        key += text.length + ':' + text;
      }
    }
    return key;
  };
}

function singleKeyIndex(
  key: <T>(read: readonly ReadKey<T>[]) => (source: T) => ScalarKey,
  int32 = false,
): EqualityKeyIndex {
  const keys = new Set<ScalarKey>();
  const integers = int32 ? new Int32KeySet() : undefined;
  function has(value: ScalarKey): boolean {
    return integers && typeof value === 'number' && (value | 0) === value
      ? integers.has(value)
      : keys.has(value);
  }
  return {
    ...(integers && { int32Members: () => integers }),
    bind(read, reserve) {
      const get = key(read);
      return {
        add(source) {
          const value = get(source);
          if (integers && typeof value === 'number' && (value | 0) === value) {
            if (!integers.has(value)) {
              reserve?.(keyEntryBytes);
              integers.addNew(value);
            }
            return;
          }
          if (reserve && !keys.has(value)) {
            reserve(keyEntryBytes + stringKeyBytes(value));
          }
          keys.add(value);
        },
        has: (source) => has(get(source)),
      };
    },
  };
}

export function equalityKeyIndex(
  types: readonly IcebergType[],
): EqualityKeyIndex {
  const firstType = types[0];
  if (
    firstType === undefined ||
    !types.every(
      (type): type is Primitive => typeof type === 'string' && hasBounds(type),
    )
  ) {
    return singleKeyIndex(
      (read) => (source) => equalKey(read.map((get) => get(source))),
    );
  }
  if (types.length === 1 && typeof firstType === 'string') {
    return singleKeyIndex((read) => {
      return scalarReader(firstType, requiredValue(
        read[0],
        "equalityKeyIndex read element",
      ));
    }, firstType === 'int');
  }

  const buckets = new Map<ScalarKey, Suffixes>();
  return {
    bind(read, reserve) {
      const first = scalarReader(requiredValue(
        types[0],
        "bind types element",
      ), requiredValue(
        read[0],
        "bind read element",
      ));
      const second = scalarReader(requiredValue(
        types[1],
        "bind types element",
      ), requiredValue(
        read[1],
        "bind read element",
      ));
      const extra = types.slice(2).map((type, index) =>
        scalarReader(type, requiredValue(read[index + 2], "bind read element")),
      );
      const rest = extra.length ? tupleReader([second, ...extra]) : second;
      return {
        add(source) {
          const prefix = first(source);
          const suffix = rest(source);
          const bucket = buckets.get(prefix);
          if (reserve && !hasSuffix(bucket, suffix)) {
            reserve(
              keyEntryBytes + stringKeyBytes(suffix) +
                (bucket === undefined ? stringKeyBytes(prefix) : 0),
            );
          }
          if (bucket === undefined) {
            buckets.set(prefix, suffix);
          } else if (bucket instanceof Set) {
            bucket.add(suffix);
          } else if (Array.isArray(bucket)) {
            if (bucket.includes(suffix)) {
              return;
            }
            if (bucket.length === 4) {
              buckets.set(prefix, new Set([...bucket, suffix]));
            } else {
              bucket.push(suffix);
            }
          } else if (!Object.is(bucket, suffix)) {
            buckets.set(prefix, [bucket, suffix]);
          }
        },
        has(source) {
          const bucket = buckets.get(first(source));
          if (bucket === undefined) {
            return false;
          }
          return hasSuffix(bucket, rest(source));
        },
      };
    },
  };
}
