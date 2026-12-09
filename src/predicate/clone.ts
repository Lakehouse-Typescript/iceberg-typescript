import type { Predicate } from './expression/types.js';

/** Clones a predicate tree while retaining local runtime evaluators. */
export function clonePredicate(predicate: Predicate): Predicate {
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
