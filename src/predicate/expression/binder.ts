import { directTerms, integerComparison, isPlainPredicate, ownPredicateValue }
  from './plain-predicate.js';
import { IcebergError } from '../../errors.js';
import type { Schema } from '../../metadata/index.js';
import { bindColumn } from '../columns/index.js';
import { bindComparison } from '../columns/comparison.js';
import { bindCompound, bindNegation } from './compound.js';
import type {
  BoundPredicate, ComparisonPredicate, Predicate, WriteDefaultFunctionResolver,
} from './types.js';

type PlanningBinder = typeof import('../index.js').bindScanPredicate;

function bindDirectComparison(
  schema: Schema, predicate: ComparisonPredicate, caseSensitive: boolean,
): BoundPredicate {
  return bindComparison(
    bindColumn(schema, predicate, caseSensitive), predicate, false,
  );
}

export function bindDirectPlanningPredicate(
  schema: Schema, predicate: Predicate, caseSensitive: boolean,
): BoundPredicate | undefined {
  if (integerComparison(predicate)) {
    return bindDirectComparison(schema, predicate, caseSensitive);
  }
  if (!isPlainPredicate(predicate)) {
    return;
  }
  const op = ownPredicateValue(predicate, 'op');
  if (op === 'and') {
    const terms = ownPredicateValue(predicate, 'predicates');
    if (directTerms(terms)) {
      return bindCompound(terms.map((term) =>
        bindDirectComparison(schema, term, caseSensitive),
      ), true);
    }
  } else if (op === 'not') {
    const term = ownPredicateValue(predicate, 'predicate');
    if (integerComparison(term)) {
      return bindNegation(bindDirectComparison(schema, term, caseSensitive));
    }
  }
}

export async function bindPlanningPredicate(
  schema: Schema,
  predicate: Predicate,
  caseSensitive: boolean | undefined,
  functions: WriteDefaultFunctionResolver | undefined,
): Promise<BoundPredicate> {
  const direct = !functions && bindDirectPlanningPredicate(
    schema, predicate, caseSensitive ?? true,
  );
  if (direct) {
    return direct;
  }
  return (await fullBinder())(schema, predicate, false, caseSensitive,
    functions);
}

export function residualPlanningBinder(
  predicate: Predicate, functions: WriteDefaultFunctionResolver | undefined,
): PlanningBinder | Promise<PlanningBinder> {
  if (!functions && (integerComparison(predicate) ||
    (isPlainPredicate(predicate) &&
      ownPredicateValue(predicate, 'op') === 'and' &&
      directTerms(ownPredicateValue(predicate, 'predicates'))))) {
    return (schema, term, _restResidual, caseSensitive = true) => {
      const bound = bindDirectPlanningPredicate(schema, term, caseSensitive);
      if (!bound) {
        throw new IcebergError('INVALID_ARGUMENT', 'Invalid comparison');
      }
      return bound;
    };
  }
  return fullBinder();
}

async function fullBinder(): Promise<PlanningBinder> {
  return (await import('../index.js')).bindScanPredicate;
}
