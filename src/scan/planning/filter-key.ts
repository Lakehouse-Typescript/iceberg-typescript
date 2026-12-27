import {
  directTerms, integerComparison, isPlainPredicate, ownPredicateValue,
  type DirectComparison,
} from '../../predicate/expression/plain-predicate.js';
import type { Predicate } from '../../predicate/expression/types.js';
import type { PlanOptions } from './plan-types.js';

function termKey({ op, column, value }: DirectComparison) {
  // A numeric literal can target a float or double. JSON merges both zeros.
  return [op, column, Object.is(value, -0) ? '-0' : value];
}

export function scanRangeCacheKey(
  where: Predicate,
  { caseSensitive = true, functions, metricsReporter }: PlanOptions,
): string | undefined {
  if (typeof caseSensitive !== 'boolean' || functions || metricsReporter ||
      !isPlainPredicate(where)) {
    return;
  }
  if (ownPredicateValue(where, 'op') === 'and') {
    const terms = ownPredicateValue(where, 'predicates');
    if (directTerms(terms)) {
      return JSON.stringify([
        caseSensitive, termKey(terms[0]), termKey(terms[1]),
      ]);
    }
  } else if (integerComparison(where)) {
    return JSON.stringify([caseSensitive, termKey(where)]);
  }
}
