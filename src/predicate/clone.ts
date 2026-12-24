import type { Predicate } from './expression/types.js';
import { validatePredicateInput } from './validation.js';

/** Clones a predicate tree while retaining local runtime evaluators. */
export function clonePredicate(input: Predicate): Predicate {
  if (
    input === null || typeof input !== 'object' || Array.isArray(input) ||
    input.op === 'and' || input.op === 'or'
  ) {
    validatePredicateInput(input);
  }
  const predicate = input;
  switch (predicate.op) {
    case 'runtime':
      return { ...predicate };
    case 'and':
    case 'or':
      return {
        op: predicate.op,
        predicates: predicate.predicates.map(clonePredicate),
      };
    case 'not':
      return {
        op: 'not',
        predicate: clonePredicate(predicate.predicate),
      };
    default:
      return structuredClone(predicate);
  }
}
