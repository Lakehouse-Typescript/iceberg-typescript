import type { Predicate } from '../predicate/types.js';
export { comparisons, isComparison, predicateSyntax, type PredicateSyntax }
  from '../expressions/stored-expression.js';

export function setPredicate(type: string, predicate: Predicate): Predicate {
  return type === 'in' ? predicate : { op: 'not', predicate };
}
