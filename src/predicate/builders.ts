import type { ColumnReference } from '../metadata/schema/fields.js';
import type { Predicate } from './expression/types.js';

export function equal(column: ColumnReference, value: unknown): Predicate {
  return { op: 'eq', column, value };
}

export function notEqual(column: ColumnReference, value: unknown): Predicate {
  return { op: 'neq', column, value };
}

export function lessThan(column: ColumnReference, value: unknown): Predicate {
  return { op: 'lt', column, value };
}

export function lessThanOrEqual(
  column: ColumnReference,
  value: unknown,
): Predicate {
  return { op: 'lte', column, value };
}

export function greaterThan(
  column: ColumnReference,
  value: unknown,
): Predicate {
  return { op: 'gt', column, value };
}

export function greaterThanOrEqual(
  column: ColumnReference,
  value: unknown,
): Predicate {
  return { op: 'gte', column, value };
}

export function inSet(
  column: ColumnReference,
  values: readonly unknown[],
): Predicate {
  if (!values.length) {
    return alwaysFalse();
  }
  return { op: 'in', column, values };
}

export function notIn(
  column: ColumnReference,
  values: readonly unknown[],
): Predicate {
  if (!values.length) {
    return alwaysTrue();
  }
  return not(inSet(column, values));
}

export function startsWith(column: ColumnReference, value: string): Predicate {
  return { op: 'starts-with', column, value };
}

export function notStartsWith(
  column: ColumnReference,
  value: string,
): Predicate {
  return { op: 'not-starts-with', column, value };
}

export function isNull(column: ColumnReference): Predicate {
  return { op: 'is-null', column };
}

export function notNull(column: ColumnReference): Predicate {
  return { op: 'not-null', column };
}

export function isNaN(column: ColumnReference): Predicate {
  return { op: 'is-nan', column };
}

export function notNaN(column: ColumnReference): Predicate {
  return { op: 'not-nan', column };
}

export function and(...predicates: Predicate[]): Predicate {
  return { op: 'and', predicates };
}

export function or(...predicates: Predicate[]): Predicate {
  return { op: 'or', predicates };
}

export function not(predicate: Predicate): Predicate {
  return { op: 'not', predicate };
}

export function alwaysTrue(): Predicate {
  return and();
}

export function alwaysFalse(): Predicate {
  return or();
}

/** Java-style namespace for the Iceberg predicate builder functions. */
const expressions = Object.freeze({
  alwaysFalse,
  alwaysTrue,
  and,
  equal,
  greaterThan,
  greaterThanOrEqual,
  in: inSet,
  isNaN,
  isNull,
  lessThan,
  lessThanOrEqual,
  not,
  notEqual,
  notIn,
  notNaN,
  notNull,
  notStartsWith,
  or,
  startsWith,
});

export { expressions as Expressions };
