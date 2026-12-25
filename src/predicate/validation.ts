import { IcebergError } from '../errors.js';
import type { Predicate } from './expression/types.js';

const operators = new Set([
  'runtime', 'and', 'or', 'not',
  'eq', 'neq', 'lt', 'lte', 'gt', 'gte', 'in',
  'starts-with', 'not-starts-with',
  'is-null', 'not-null', 'is-nan', 'not-nan',
  'bbox-intersects',
]);

function checkPredicate(input: unknown): asserts input is Predicate {
  if (input === null || typeof input !== 'object' || Array.isArray(input)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected an Iceberg predicate');
  }
  if (!('op' in input) || typeof input.op !== 'string' ||
      !operators.has(input.op)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Unknown predicate operator');
  }
  if (
    (input.op === 'and' || input.op === 'or') &&
    (!('predicates' in input) || !Array.isArray(input.predicates))
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Compound predicates require a predicates array',
    );
  }
}

export function validatePredicateInput(input: unknown): Predicate {
  checkPredicate(input);
  return input;
}
