import { IcebergError } from '../errors.js';
import type { IcebergType, Primitive, Schema } from '../metadata/index.js';
import { bindColumn, bindPrefix, bindSpecial } from './column.js';
import { bindComparison } from './column-comparison.js';
import { bindSpatial } from './spatial.js';
import { bindExpressionPredicate } from './expression-predicate.js';
import { valueBinder } from './expression-values.js';
import { bindCompound, bindNegation } from './compound.js';
import type {
  BoundPredicate, BoundValue,
  ExpressionBinding, Predicate, ValueExpression, WriteDefaultFunctionResolver,
} from './types.js';

export { isOutsideFiniteFloatRange } from './column-comparison.js';
export { statsTransformKey } from './statistics.js';
export type {
  BoundPredicate,
  Comparison,
  IntegerMembership,
  Predicate,
  PredicateBloom,
  PredicateMetrics,
  StringMembership,
  ValueExpression,
  ValueRange,
  VariantField,
  WriteDefaultFunctionResolver,
} from './types.js';

function bindValues(schema: Schema, binding: ExpressionBinding) {
  return valueBinder(schema, binding, (predicate) =>
    bindPredicateWith(schema, predicate, binding),
  );
}

export function bindConstantValue(
  schema: Schema,
  expression: ValueExpression,
  resolveFunction: WriteDefaultFunctionResolver,
  hint?: IcebergType,
): { type: IcebergType; evaluate(): unknown } {
  const bind = bindValues(schema, {
    caseSensitive: true, restResidual: false, resolveFunction,
  });
  const result = bind(expression, hint);
  if (result.fieldIds.size) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Write-default expressions cannot reference fields',
    );
  }
  return { type: result.type, evaluate: () => result.evaluate({}) };
}

export function bindStoredRowValue(
  schema: Schema,
  expression: ValueExpression,
  hint: Primitive,
  resolveFunction?: WriteDefaultFunctionResolver,
): Pick<BoundValue, 'type' | 'fieldIds' | 'evaluate' | 'statsKey'> {
  const bind = bindValues(schema, {
    caseSensitive: true, restResidual: false, resolveFunction,
  });
  return bind(expression, hint);
}

/**
 * Binds a predicate to a schema. The result evaluates rows and column batches,
 * tests file metrics and partition values, and reports the fields it reads.
 *
 * Legacy REST residuals use Java's ordering for null and NaN.
 */
export function bindPredicate(
  schema: Schema,
  predicate: Predicate,
  restResidual = false,
  caseSensitive = true,
  resolveFunction?: WriteDefaultFunctionResolver,
): BoundPredicate {
  return bindPredicateWith(schema, predicate, {
    restResidual,
    caseSensitive,
    resolveFunction,
  });
}

export function bindScanPredicate(
  schema: Schema,
  predicate: Predicate,
  restResidual = false,
  caseSensitive = true,
  resolveFunction?: WriteDefaultFunctionResolver,
  onFloatPromotion?: () => void,
): BoundPredicate {
  return bindPredicateWith(schema, predicate, {
    restResidual,
    caseSensitive,
    resolveFunction,
    builtInAliases: !restResidual,
    onFloatPromotion,
  });
}

function bindPredicateWith(
  schema: Schema,
  predicate: Predicate,
  binding: ExpressionBinding,
): BoundPredicate {
  const { restResidual, caseSensitive } = binding;
  if (predicate.op === 'and' || predicate.op === 'or') {
    return bindCompound(
      predicate.predicates.map((child) =>
        bindPredicateWith(schema, child, binding),
      ),
      predicate.op === 'and',
    );
  }
  if (predicate.op === 'not') {
    return bindNegation(
      bindPredicateWith(schema, predicate.predicate, binding),
    );
  }
  if (!('column' in predicate)) {
    if ('left' in predicate || 'child' in predicate) {
      return bindExpressionPredicate(
        predicate, bindValues(schema, binding), binding.onFloatPromotion,
      );
    }
    throw new IcebergError('INVALID_ARGUMENT', 'Unknown predicate operator');
  }
  const column = bindColumn(schema, predicate, caseSensitive);
  switch (predicate.op) {
    case 'bbox-intersects':
      return bindSpatial(column, predicate);
    case 'starts-with':
    case 'not-starts-with':
      return bindPrefix(column, predicate);
    case 'is-null':
    case 'not-null':
    case 'is-nan':
    case 'not-nan':
      return bindSpecial(column, predicate);
    default:
      return bindComparison(column, predicate, restResidual);
  }
}
