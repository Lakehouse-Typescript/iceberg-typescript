import { IcebergError } from '../errors.js';
import type { Predicate } from './expression/types.js';

const operators = new Set([
  'runtime', 'and', 'or', 'not',
  'eq', 'neq', 'lt', 'lte', 'gt', 'gte', 'in',
  'starts-with', 'not-starts-with',
  'is-null', 'not-null', 'is-nan', 'not-nan',
  'bbox-intersects',
]);

export function validatePredicateInput(input: unknown): Predicate {
  if (input === null || typeof input !== 'object' || Array.isArray(input)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected an Iceberg predicate');
  }
  const predicate = input as Predicate;
  if (typeof predicate.op !== 'string' || !operators.has(predicate.op)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Unknown predicate operator');
  }
  if (
    (predicate.op === 'and' || predicate.op === 'or') &&
    !Array.isArray(predicate.predicates)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Compound predicates require a predicates array',
    );
  }
  return predicate;
}
