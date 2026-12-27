import { types } from 'node:util';
import type { ComparisonPredicate } from './types.js';

export function ownPredicateValue(predicate: object, key: string): unknown {
  return Object.getOwnPropertyDescriptor(predicate, key)?.value;
}

export function isPlainPredicate(value: unknown): value is object {
  return typeof value === 'object' && value !== null &&
    !types.isProxy(value) && Object.getPrototypeOf(value) === Object.prototype;
}

const arrayMap = Array.prototype.map;

export type DirectComparison =
  Extract<ComparisonPredicate, { value: unknown }> &
  { column: string; value: number };

export function integerComparison(value: unknown): value is DirectComparison {
  if (!isPlainPredicate(value) || 'transform' in value) {
    return false;
  }
  const op = ownPredicateValue(value, 'op');
  const literal = ownPredicateValue(value, 'value');
  return (op === 'eq' || op === 'neq' || op === 'lt' || op === 'lte' ||
    op === 'gt' || op === 'gte') &&
    typeof ownPredicateValue(value, 'column') === 'string' &&
    Number.isSafeInteger(literal);
}

export function directTerms(value: unknown):
  value is [DirectComparison, DirectComparison] {
  return !types.isProxy(value) && Array.isArray(value) && value.length === 2 &&
    Object.getPrototypeOf(value) === Array.prototype &&
    !Object.hasOwn(value, 'map') && !Object.hasOwn(value, 'constructor') &&
    Array.prototype.map === arrayMap &&
    integerComparison(ownPredicateValue(value, '0')) &&
    integerComparison(ownPredicateValue(value, '1'));
}
