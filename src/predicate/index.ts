import { IcebergError } from '../errors.js';
import type { IcebergType, Primitive, Schema } from '../metadata/index.js';
import { bindColumn, bindPrefix, bindSpecial } from './columns/index.js';
import { bindComparison } from './columns/comparison.js';
import { bindSpatial } from './spatial.js';
import { bindExpressionPredicate } from './expression/predicate.js';
import { valueBinder } from './expression/values.js';
import { bindCompound, bindNegation } from './expression/compound.js';
import type {
  BoundPredicate, BoundValue,
  ExpressionBinding, Predicate, ValueExpression, WriteDefaultFunctionResolver,
} from './expression/types.js';

export {
  Expressions,
  alwaysFalse,
  alwaysTrue,
  and,
  equal,
  greaterThan,
  greaterThanOrEqual,
  inSet,
  isNaN,
  isNull,
  lessThan,
  lessThanOrEqual,
  not,
  notEqual,
  notIn,
  notNaN,
  notNull,
  notStartsWith,
  or,
  startsWith,
} from './builders.js';

const predicateOperators = new Set([
  'runtime', 'and', 'or', 'not',
  'eq', 'neq', 'lt', 'lte', 'gt', 'gte', 'in',
  'starts-with', 'not-starts-with',
  'is-null', 'not-null', 'is-nan', 'not-nan',
  'bbox-intersects',
]);

export { isOutsideFiniteFloatRange } from './columns/comparison.js';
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
} from './expression/types.js';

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
  input: Predicate,
  binding: ExpressionBinding,
): BoundPredicate {
  const predicate = validatePredicateInput(input);
  if (predicate.op === 'runtime') {
    return bindRuntimePredicate(schema, predicate);
  }
  if (predicate.op === 'and' || predicate.op === 'or') {
    return bindCompoundPredicate(schema, predicate, binding);
  }
  if (predicate.op === 'not') {
    return bindNegation(
      bindPredicateWith(schema, predicate.predicate, binding),
    );
  }
  if (
    !('column' in predicate) &&
    ('left' in predicate || 'child' in predicate)
  ) {
    return bindExpressionPredicate(
      predicate, bindValues(schema, binding), binding.onFloatPromotion,
    );
  }
  return bindColumnPredicate(schema, predicate, binding);
}

function validatePredicateInput(input: Predicate): Predicate {
  if (!predicateOperators.has(String(input.op))) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown predicate operator ${String(input.op)}`,
    );
  }
  return input;
}

function bindRuntimePredicate(
  schema: Schema,
  predicate: Extract<Predicate, { op: 'runtime' }>,
): BoundPredicate {
  if (typeof predicate.evaluate !== 'function') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Runtime predicates require an evaluate function',
    );
  }
  const ids: number[] = [];
  const collectType = (type: IcebergType) => {
    if (typeof type === 'string') {
      return;
    }
    if (type.type === 'struct') {
      for (const field of type.fields) {
        ids.push(field.id);
        collectType(field.type);
      }
    } else if (type.type === 'list') {
      ids.push(type['element-id']);
      collectType(type.element);
    } else {
      ids.push(type['key-id'], type['value-id']);
      collectType(type.key);
      collectType(type.value);
    }
  };
  for (const field of schema.fields) {
    ids.push(field.id);
    collectType(field.type);
  }
  const fieldIds = new Set(ids);
  return {
    fieldIds,
    fullFieldIds: ids,
    evaluate: (row) => predicate.evaluate(row),
    mightMatch: () => true,
    allMatch: () => false,
    project: () => () => true,
  };
}

function bindCompoundPredicate(
  schema: Schema,
  predicate: Extract<Predicate, { op: 'and' | 'or' }>,
  binding: ExpressionBinding,
): BoundPredicate {
  if (!isArrayValue(predicate.predicates)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Compound predicates require a predicates array',
    );
  }
  return bindCompound(
    predicate.predicates.map((child) =>
      bindPredicateWith(schema, child, binding),
    ),
    predicate.op === 'and',
  );
}

function bindColumnPredicate(
  schema: Schema,
  predicate: Predicate,
  binding: ExpressionBinding,
): BoundPredicate {
  const { restResidual, caseSensitive } = binding;
  if (!('column' in predicate)) {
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
    case 'in':
      if (!Array.isArray(predicate.values)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'In predicates require a values array',
        );
      }
      return bindComparison(column, predicate, restResidual);
    case 'eq':
    case 'neq':
    case 'lt':
    case 'lte':
    case 'gt':
    case 'gte':
      if (!Object.hasOwn(predicate, 'value')) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Comparison predicate ${predicate.op} requires a value`,
        );
      }
      return bindComparison(column, predicate, restResidual);
    default:
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid predicate operator',
      );
  }
}

function isArrayValue(value: unknown): boolean {
  return Array.isArray(value);
}
