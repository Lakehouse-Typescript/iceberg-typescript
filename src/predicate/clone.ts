import { IcebergError } from '../errors.js';
import { parseFunctionReference } from '../expressions/function.js';
import type { ColumnReference } from '../metadata/schema/fields.js';
import {
  array, integer, isRecord, isStringArray, object,
} from '../metadata/schema/values.js';
import type { ExpressionPredicate, Predicate, ValueExpression }
  from './expression/types.js';

function cloneValue<T>(value: T): T {
  try {
    return structuredClone(value);
  } catch (cause) {
    if (!isRecord(cause) || cause.name !== 'DataCloneError') {
      throw cause;
    }
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid value in Iceberg predicate', { cause },
    );
  }
}

function checkColumn(value: unknown): void {
  if (typeof value !== 'string' && !isStringArray(value)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid filter column');
  }
}

type ResolveColumn = (reference: ColumnReference) => ColumnReference;

function cloneExpression(
  value: ValueExpression, resolve?: ResolveColumn,
): ValueExpression {
  object(value, 'filter expression');
  if (value.type === 'apply') {
    array(value.arguments, 'filter function arguments');
    return {
      ...value,
      function: parseFunctionReference(value.function),
      arguments: Array.from(value.arguments, (arg) => {
        object(arg, 'filter function argument');
        return 'op' in arg
          ? clonePredicate(arg, resolve) : cloneExpression(arg, resolve);
      }),
    };
  }
  if (value.type === 'extract') {
    return {
      ...value,
      path: cloneValue(value.path),
      source: cloneExpression(value.source, resolve),
    };
  }
  if (value.type === 'reference') {
    if ('id' in value) {
      integer(value.id, 'filter field ID');
    } else {
      checkColumn(value.name);
      if (resolve) {
        return { type: 'reference', name: resolve(cloneValue(value.name)) };
      }
    }
  } else if (value.type !== 'literal') {
    throw new IcebergError('INVALID_ARGUMENT', 'Unknown filter expression');
  }
  return cloneValue(value);
}

function cloneExpressionPredicate(
  predicate: ExpressionPredicate, resolve?: ResolveColumn,
): ExpressionPredicate {
  const unary = predicate.op === 'in' || predicate.op === 'is-null' ||
    predicate.op === 'not-null' || predicate.op === 'is-nan' ||
    predicate.op === 'not-nan';
  if (unary !== ('child' in predicate) || unary === ('left' in predicate)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', `Invalid operands for filter ${predicate.op}`,
    );
  }
  if ('left' in predicate) {
    return {
      ...predicate,
      left: cloneExpression(predicate.left, resolve),
      right: cloneExpression(predicate.right, resolve),
    };
  }
  const child = cloneExpression(predicate.child, resolve);
  if (predicate.op !== 'in') {
    return { ...predicate, child };
  }
  for (const item of array(predicate.values, 'filter literals')) {
    if (!isRecord(item) || item.type !== 'literal') {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Expected a literal in a filter set',
      );
    }
  }
  return { ...predicate, child, values: cloneValue(predicate.values) };
}

/** Clones a predicate tree while retaining local runtime evaluators. */
export function clonePredicate(
  predicate: Predicate, resolve?: ResolveColumn,
): Predicate {
  object(predicate, 'filter');
  switch (predicate.op) {
    case 'runtime':
      return { ...predicate };
    case 'and':
    case 'or':
      array(predicate.predicates, 'compound filter predicates');
      return {
        op: predicate.op,
        predicates: Array.from(predicate.predicates, (item) =>
          clonePredicate(item, resolve)),
      };
    case 'not':
      return {
        op: 'not',
        predicate: clonePredicate(predicate.predicate, resolve),
      };
    default:
      if (predicate.op === 'bbox-intersects' || 'column' in predicate) {
        checkColumn(predicate.column);
        const copy = cloneValue(predicate);
        if (resolve) {
          copy.column = resolve(copy.column);
        }
        return copy;
      }
      // Custom executors may accept other leaf operators. The Iceberg
      // binder validates operators when the filter is used.
      return 'left' in predicate || 'child' in predicate
        ? cloneExpressionPredicate(predicate, resolve)
        : cloneValue(predicate);
  }
}
