import { isArray, isRecord } from '../metadata/index.js';
import type { Predicate } from '../predicate/index.js';
import { invalid } from './arguments.js';

const comparisons = new Set<unknown>(['eq', 'neq', 'lt', 'lte', 'gt', 'gte']);
const specials = new Set<unknown>(['is-null', 'not-null', 'is-nan', 'not-nan']);

function validColumn(column: unknown): boolean {
  return typeof column === 'string' ||
    (isArray(column) && column.length > 0 &&
      column.every((part) => typeof part === 'string'));
}

function validValue(value: unknown): boolean {
  if (!isRecord(value)) {
    return false;
  }
  switch (value.type) {
    case 'literal':
      return Object.hasOwn(value, 'value');
    case 'reference':
      return validColumn(value.name) || Number.isSafeInteger(value.id);
    case 'extract':
      return validValue(value.source) && isArray(value.path) &&
        value.path.every((part) => typeof part === 'string') &&
        typeof value['data-type'] === 'string';
    case 'apply':
      return isArray(value.arguments) &&
        value.arguments.every((arg) => validValue(arg) || validPredicate(arg));
    default:
      return false;
  }
}

function validPredicate(value: unknown): value is Predicate {
  if (!isRecord(value)) {
    return false;
  }
  const { column, left, right, child, transform } = value;
  const columnTerm = validColumn(column);
  const binary = () => validValue(left) && validValue(right);
  if ('column' in value && (!columnTerm ||
      (transform !== undefined && typeof transform !== 'string'))) {
    return false;
  }
  if (comparisons.has(value.op)) {
    return columnTerm ? Object.hasOwn(value, 'value') : binary();
  }
  if (specials.has(value.op)) {
    return columnTerm || validValue(child);
  }
  switch (value.op) {
    case 'and':
    case 'or':
      return isArray(value.predicates) &&
        value.predicates.every(validPredicate);
    case 'not':
      return validPredicate(value.predicate);
    case 'starts-with':
    case 'not-starts-with':
      return columnTerm ? typeof value.value === 'string' : binary();
    case 'in':
      return isArray(value.values) && (columnTerm || (validValue(child) &&
        value.values.every(validValue)));
    case 'bbox-intersects':
      return columnTerm && isRecord(value.bounds);
    default:
      return false;
  }
}

export function requirePredicate(value: unknown): Predicate {
  if (value === undefined) {
    invalid('Pass --where with an Iceberg predicate');
  }
  if (!validPredicate(value)) {
    invalid('Expected a valid Iceberg predicate for --where');
  }
  return value;
}
