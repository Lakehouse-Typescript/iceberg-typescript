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

type Integral = number | bigint;
type KeyGap = { left: Integral; right: Integral };

// After the IN limit, keep one open interval known to contain no source key.
// Later keys may shrink it, never widen it across an observed key.
function largestGap(values: Set<Integral>): KeyGap | undefined {
  const sorted = [...values].sort((a, b) => a < b ? -1 : Number(a > b));
  let largest = 1n;
  let gap: KeyGap | undefined;
  let previous: Integral | undefined;
  for (const value of sorted) {
    if (previous !== undefined) {
      const width = BigInt(value) - BigInt(previous);
      if (width > largest) {
        gap = { left: previous, right: value };
        largest = width;
      }
    }
    previous = value;
  }
  return gap;
}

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
    distinct: Set<Integral> | undefined;
    gap?: KeyGap | undefined;
    lower: unknown;
    upper: unknown;
    nulls: boolean;
    nans: boolean;
  }[] = keys.map(({ column, type }) => ({
    column,
    type,
    values: [],
    distinct: !exact && (type === 'int' || type === 'long')
      ? new Set<Integral>() : undefined,
    lower: undefined,
    upper: undefined,
    nulls: false,
    nans: false,
  }));
  function recordDistinct(
    range: (typeof ranges)[number],
    value: unknown,
  ): void {
    if (typeof value !== 'number' && typeof value !== 'bigint') {
      return;
    }
    const { distinct, gap } = range;
    if (distinct) {
      distinct.add(value);
      if (distinct.size > maxIntegralCandidates) {
        range.gap = largestGap(distinct);
        range.distinct = undefined;
      }
    } else if (!gap && (range.type === 'int' || range.type === 'long')) {
      // Sorted sources may first cross a gap well after the IN limit.
      const { lower, upper } = range;
      if ((typeof upper === 'number' || typeof upper === 'bigint') &&
          value > upper && BigInt(value) - BigInt(upper) > 1n) {
        range.gap = { left: upper, right: value };
      } else if ((typeof lower === 'number' || typeof lower === 'bigint') &&
          value < lower && BigInt(lower) - BigInt(value) > 1n) {
        range.gap = { left: value, right: lower };
      }
    } else if (gap && value > gap.left && value < gap.right) {
      if (BigInt(value) - BigInt(gap.left) > BigInt(gap.right) - BigInt(value)) {
        gap.right = value;
      } else {
        gap.left = value;
      }
      if (BigInt(gap.right) - BigInt(gap.left) === 1n) {
        range.gap = undefined;
      }
    }
  }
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
        recordDistinct(range, value);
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
      const between = (min: unknown, max: unknown): Predicate => ({
        op: 'and',
        predicates: [
          { op: 'gte', column, value: min },
          { op: 'lte', column, value: max },
        ],
      });
      if (range.gap) {
        matches.push(between(lower, range.gap.left), between(range.gap.right, upper));
      } else {
        matches.push(between(lower, upper));
      }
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
