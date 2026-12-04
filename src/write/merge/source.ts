import { identifierFields } from '../../metadata/schema/constraints.js';
import type { ScalarKey } from '../../deletes/equality-key-index.js';
import { IcebergError } from '../../errors.js';
import { columnPath, fieldPath, type ColumnReference }
  from '../../metadata/schema/fields.js';
import { isRecord, object } from '../../metadata/index.js';
import type { Field, Primitive, Schema, TableMetadata }
  from '../../metadata/index.js';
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
): Promise<Map<ScalarKey, SourceRow[]>> {
  const source = new Map<ScalarKey, SourceRow[]>();
  const nullMatches = typeof nullKeysMatch === 'boolean'
    ? keys.map(() => nullKeysMatch)
    : nullKeysMatch;
  if (nullMatches.length !== keys.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'nullKeysMatch must have one entry for each merge key',
    );
  }
  for await (const input of writeInput(rows, signal)) {
    const row = copyWriteRow(object(input, 'merge source row'));
    const values = keys.map((key) => sourceValue(row, key));
    const matchable = sourceMatchable?.(row) !== false && values.every(
      (value, index) => value !== null || nullMatches[index] === true,
    );
    const identity = matchable ? keyForSource(values) : Symbol();
    const entry = { row, values, matched: false, matchable };
    const matches = source.get(identity);
    if (matches) {
      matches.push(entry);
    } else {
      source.set(identity, [entry]);
    }
  }
  return source;
}

export function candidateFilter(
  keys: readonly MergeKey[],
  source: ReadonlyMap<ScalarKey, SourceRow[]>,
): Predicate {
  const exact = source.size <= 32;
  const predicates = keys.map(({ column, type }, index): Predicate => {
    const values: unknown[] = [];
    let lower: unknown;
    let upper: unknown;
    let nulls = false;
    let nans = false;
    for (const entries of source.values()) {
      const [entry] = entries;
      if (!entry) {
        continue;
      }
      const { values: tuple, matchable } = entry;
      if (!matchable) {
        continue;
      }
      const value = tuple[index];
      if (value === null) {
        nulls = true;
      } else if (Number.isNaN(value)) {
        nans = true;
      } else if (exact) {
        values.push(value);
      } else {
        if (lower === undefined || compareValues(type, value, lower) < 0) {
          lower = value;
        }
        if (upper === undefined || compareValues(type, value, upper) > 0) {
          upper = value;
        }
      }
    }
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
    if (lower !== undefined) {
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
