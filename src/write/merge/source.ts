import { identifierFields } from '../../metadata/schema/constraints.js';
import type { ScalarKey } from '../../deletes/equality-key-index.js';
import { IcebergError } from '../../errors.js';
import {
  columnPath,
  fieldPath,
  type ColumnReference,
} from '../../metadata/schema/fields.js';
import { isRecord, object } from '../../metadata/index.js';
import type {
  Field,
  Primitive,
  Schema,
  TableMetadata,
} from '../../metadata/index.js';
import { compareValues, hasBounds } from '../../metrics/index.js';
import type { Predicate } from '../../predicate/index.js';
import { primitiveValue } from '../../values/index.js';
import type { Row } from './index.js';
import { writeInput } from '../control.js';
import { copyWriteRow } from '../rows/copy.js';
import type { Rows } from '../index.js';

export interface MergeKey {
  path: readonly Field[];
  column: readonly string[];
  type: Primitive;
}

export interface SourceRow {
  values: unknown[];
  row: Row;
  matched: boolean;
  matchable: boolean;
  patchKeys?: string[];
}

/** Stores a merge source. Changes to matched and patchKeys must persist. */
export interface MergeSourceIndex {
  readonly size: number;
  add(key: ScalarKey, entry: SourceRow): void;
  get(key: ScalarKey): SourceRow[] | undefined;
  /** Streams rows for a key when the index is backed by external storage. */
  matches?(key: ScalarKey): Iterable<SourceRow, void, unknown>;
  rows(): Iterable<SourceRow, void, unknown>;
  representatives(): Iterable<SourceRow, void, unknown>;
  finishInput?(): void | Promise<void>;
  close(): void | Promise<void>;
}

class MemoryMergeSourceIndex implements MergeSourceIndex {
  private readonly entries = new Map<ScalarKey, SourceRow[]>();

  get size(): number {
    return this.entries.size;
  }

  add(key: ScalarKey, entry: SourceRow): void {
    const matches = this.entries.get(key);
    if (matches) {
      matches.push(entry);
    } else {
      this.entries.set(key, [entry]);
    }
  }

  get(key: ScalarKey): SourceRow[] | undefined {
    return this.entries.get(key);
  }

  *rows(): Generator<SourceRow, void, unknown> {
    for (const entries of this.entries.values()) {
      yield* entries;
    }
  }

  *representatives(): Generator<SourceRow, void, unknown> {
    for (const entries of this.entries.values()) {
      if (entries[0]) {
        yield entries[0];
      }
    }
  }

  close(): void {
    this.entries.clear();
  }
}

export function mergeKeys(
  table: TableMetadata,
  schema: Schema,
  references?: readonly ColumnReference[],
): MergeKey[] {
  const paths =
    references === undefined
      ? (identifierFields(table, schema) ?? []).map((id) =>
          fieldPath(schema.fields, id),
        )
      : references.map((reference) => columnPath(schema.fields, reference));
  if (!paths.length && references === undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Merge requires keys or table identifier fields',
    );
  }
  const ids = new Set<number>();
  return paths.map((path) => {
    const field = path?.at(-1);
    if (
      !path ||
      !field ||
      typeof field.type !== 'string' ||
      !hasBounds(field.type)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Merge keys must name comparable primitive columns',
      );
    }
    if (ids.has(field.id)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Duplicate merge key column ${field.name}`,
      );
    }
    ids.add(field.id);
    return { path, column: path.map((part) => part.name), type: field.type };
  });
}

function sourceValue(row: Row, key: MergeKey): unknown {
  let value: unknown = row;
  for (const { name } of key.path) {
    if (value === null) {
      return null;
    }
    if (!isRecord(value) || !Object.hasOwn(value, name)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Missing merge source key ${key.column.join('.')}`,
      );
    }
    value = value[name];
    if (value === undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Undefined merge source key ${key.column.join('.')}`,
      );
    }
  }
  return value === null ? null : primitiveValue(key.type, value);
}

export async function mergeSource(
  rows: Rows,
  keys: readonly MergeKey[],
  keyForSource: (values: unknown[]) => ScalarKey,
  nullKeysMatch: boolean | readonly boolean[],
  signal?: AbortSignal,
  sourceMatchable?: (row: Readonly<Row>) => boolean,
  createIndex?: () => Promise<MergeSourceIndex>,
): Promise<MergeSourceIndex> {
  const nullMatches =
    typeof nullKeysMatch === 'boolean'
      ? keys.map(() => nullKeysMatch)
      : nullKeysMatch;
  if (nullMatches.length !== keys.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'nullKeysMatch must have one entry for each merge key',
    );
  }
  signal?.throwIfAborted();
  const source: MergeSourceIndex = createIndex
    ? await createIndex()
    : new MemoryMergeSourceIndex();
  try {
    let visited = 0;
    for await (const input of writeInput(rows, signal)) {
      if (signal && ++visited % 16_384 === 0) {
        await new Promise<void>((resolve) => setTimeout(resolve, 0));
        signal.throwIfAborted();
      }
      const row = copyWriteRow(object(input, 'merge source row'));
      const values = keys.map((key) => sourceValue(row, key));
      const matchable =
        sourceMatchable?.(row) !== false &&
        values.every(
          (value, index) => value !== null || nullMatches[index] === true,
        );
      const identity = matchable ? keyForSource(values) : Symbol();
      source.add(identity, { row, values, matched: false, matchable });
    }
    await source.finishInput?.();
    return source;
  } catch (error) {
    await source.close();
    throw error;
  }
}

// Keep sparse integral keys precise up to the Java inclusive metrics IN limit.
const maxIntegralCandidates = 200;

export async function candidateFilter(
  keys: readonly MergeKey[],
  source: MergeSourceIndex,
  signal?: AbortSignal,
  equalSignedZeros = false,
): Promise<Predicate> {
  const exact = source.size <= 32;
  const ranges: {
    column: readonly string[];
    type: Primitive;
    values: unknown[];
    distinct: Set<unknown> | undefined;
    lower: unknown;
    upper: unknown;
    nulls: boolean;
    nans: boolean;
  }[] = keys.map(({ column, type }) => ({
    column,
    type,
    values: [],
    distinct: !exact && (type === 'int' || type === 'long')
      ? new Set<unknown>() : undefined,
    lower: undefined,
    upper: undefined,
    nulls: false,
    nans: false,
  }));
  let visited = 0;
  for (const { values: tuple, matchable } of source.representatives()) {
    signal?.throwIfAborted();
    if (signal && ++visited % 16_384 === 0) {
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      signal.throwIfAborted();
    }
    if (!matchable) {
      continue;
    }
    for (const [index, range] of ranges.entries()) {
      const { type } = range;
      const value = tuple[index];
      const zero =
        equalSignedZeros &&
        (type === 'float' || type === 'double') &&
        value === 0;
      if (value === null) {
        range.nulls = true;
      } else if (Number.isNaN(value)) {
        range.nans = true;
      } else if (exact) {
        if (zero) {
          range.values.push(-0, 0);
        } else {
          range.values.push(value);
        }
      } else {
        if (range.distinct) {
          range.distinct.add(value);
          if (range.distinct.size > maxIntegralCandidates) {
            range.distinct = undefined;
          }
        }
        const lower = zero ? -0 : value;
        const upper = zero ? 0 : value;
        if (
          range.lower === undefined ||
          compareValues(type, lower, range.lower) < 0
        ) {
          range.lower = lower;
        }
        if (
          range.upper === undefined ||
          compareValues(type, upper, range.upper) > 0
        ) {
          range.upper = upper;
        }
      }
    }
  }
  const predicates = ranges.map((range): Predicate => {
    const { column, values, lower, upper, nulls, nans } = range;
    const matches: Predicate[] = [];
    if (nulls) {
      matches.push({ op: 'is-null', column });
    }
    if (nans) {
      matches.push({ op: 'is-nan', column });
    }
    if (values.length) {
      matches.push({ op: 'in', column, values });
    }
    if (range.distinct?.size) {
      matches.push({ op: 'in', column, values: [...range.distinct] });
    } else if (lower !== undefined) {
      matches.push({
        op: 'and',
        predicates: [
          { op: 'gte', column, value: lower },
          { op: 'lte', column, value: upper },
        ],
      });
    }
    const [first] = matches;
    return matches.length === 1 && first
      ? first
      : { op: 'or', predicates: matches };
  });
  const [first] = predicates;
  return predicates.length === 1 && first ? first : { op: 'and', predicates };
}

export function checkValue(
  name: string,
  value: unknown,
  fields: ReadonlySet<string>,
  label: string,
): void {
  if (!fields.has(name)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown ${label} column ${name}`,
    );
  }
  if (value === undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Undefined ${label} value for ${name}`,
    );
  }
}

export function checkedValues(
  value: unknown,
  fields: ReadonlySet<string>,
  label: string,
): Row {
  const row = object(value, label);
  for (const [name, item] of Object.entries(row)) {
    checkValue(name, item, fields, label);
  }
  return row;
}
