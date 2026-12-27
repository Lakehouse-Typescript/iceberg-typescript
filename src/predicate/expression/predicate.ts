import { IcebergError } from '../../errors.js';
import { sameIcebergType } from '../../metadata/schema/schema.js';
import { string } from '../../metadata/schema/values.js';
import type { Primitive } from '../../metadata/index.js';
import { isVectorType } from '../../metadata/schema/vector.js';
import { compareIntegers, compareValues, hasBounds }
  from '../../metrics/bounds-values.js';
import {
  bindIn, bindNullPredicate, coefficientSet, compareExpressionValues,
  equalityTest, ownedLiteral, testSpecial,
} from './comparison.js';
import { bindPair, checkedConstant, decimalOperand, type BindValue }
  from './values.js';
import {
  mayMatchKind, prefixMightMatch,
  statsMetricsField, valueKinds,
} from '../statistics.js';
import { metricRange, rangesMightMatch } from './metrics.js';
import type {
  BoundPredicate, BoundValue, Comparison, ExpressionPredicate, MetricsField,
  Special, ValueExpression, ValueKinds,
} from './types.js';
import {
  alignedType, combinedFieldIds, evaluateAs, promoteValue,
  type ComparablePrimitive,
} from './value-types.js';

type BinaryPredicate = Extract<ExpressionPredicate, { left: ValueExpression }>;
type SetPredicate = Extract<ExpressionPredicate, { op: 'in' }>;

function isComparablePrimitive(
  type: Primitive,
): type is ComparablePrimitive {
  return hasBounds(type) || isVectorType(type);
}

function expressionFilter(
  operands: readonly BoundValue[],
  evaluate: BoundPredicate['evaluate'],
  mightMatch: BoundPredicate['mightMatch'],
  bloomFields?: BoundPredicate['bloomFields'],
): BoundPredicate {
  return {
    fieldIds: combinedFieldIds(operands),
    variantFields: operands.flatMap(({ variant }) => variant ? [variant] : []),
    fullFieldIds: operands.flatMap((operand) =>
      operand.variant ? [] : [...operand.fieldIds],
    ),
    evaluate,
    mightMatch,
    ...(bloomFields && { bloomFields }),
    project: () => () => true,
  };
}

function bindExpressionPrefix(
  predicate: BinaryPredicate,
  left: BoundValue,
  right: BoundValue,
  type: Primitive,
): BoundPredicate {
  if (type !== 'string' || predicate.right.type !== 'literal') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Prefix predicate requires a string literal',
    );
  }
  const prefix = string(right.evaluate({}), 'prefix literal');
  const startsWith = predicate.op === 'starts-with';
  return expressionFilter(
    [left],
    (row) => {
      const value = left.evaluate(row);
      return (
        (value != null &&
          string(value, 'prefix operand').startsWith(prefix)) === startsWith
      );
    },
    (file, negated = false) => {
      if (file.recordCount === 0n) {
        return false;
      }
      const matchesPrefix = startsWith !== negated;
      const field = statsMetricsField(file, left.field, left.statsKey);
      if (field) {
        return prefixMightMatch(
          file,
          field,
          prefix,
          matchesPrefix,
          !matchesPrefix,
        );
      }
      const variant = left.variant;
      if (!variant) {
        return true;
      }
      const range = metricRange(
        file,
        predicate.left,
        { ...left, variant },
        type,
      );
      if (!matchesPrefix && range.nulls) {
        return true;
      }
      if (!range.ordinary) {
        return false;
      }
      const { lower: min, upper: max } = range;
      if (
        (min !== undefined && typeof min !== 'string') ||
        (max !== undefined && typeof max !== 'string')
      ) {
        return true;
      }
      if (!matchesPrefix) {
        return !min?.startsWith(prefix) || !max?.startsWith(prefix);
      }
      return (
        (max === undefined || compareValues('string', max, prefix) >= 0) &&
        (min === undefined ||
          min.startsWith(prefix) ||
          compareValues('string', min, prefix) <= 0)
      );
    },
  );
}

function bindExpressionComparison(
  predicate: BinaryPredicate,
  left: BoundValue,
  right: BoundValue,
  type: Primitive,
  op: Comparison,
): BoundPredicate {
  let literalSide: BoundValue | undefined;
  if (
    predicate.left.type === 'literal' && right.type === type && right.field
  ) {
    literalSide = left;
  } else if (
    predicate.right.type === 'literal' && left.type === type && left.field
  ) {
    literalSide = right;
  } else {
    literalSide = undefined;
  }
  let bloomField: MetricsField | undefined;
  if (literalSide === left) {
    bloomField = right.field;
  } else if (literalSide === right) {
    bloomField = left.field;
  } else {
    bloomField = undefined;
  }
  const bloomLiteral = literalSide && evaluateAs(literalSide, type, {});
  const unscaled = left.decimalCoefficient || right.decimalCoefficient;
  const operand = unscaled ? decimalOperand : evaluateAs;
  const compare = unscaled ? compareIntegers : compareValues;
  return expressionFilter(
    [left, right],
    (row) =>
      compareExpressionValues(
        type,
        op,
        operand(left, type, row),
        operand(right, type, row),
        compare,
      ),
    (file, negated = false) => {
      if (file.recordCount === 0n) {
        return false;
      }
      const a = metricRange(file, predicate.left, left, type);
      const b = metricRange(file, predicate.right, right, type);
      if (a && b && !rangesMightMatch(type, op, a, b, negated)) {
        return false;
      }
      return (
        !bloomField ||
        !equalityTest(op, negated) ||
        file.mightContain?.(bloomField.id, type, bloomLiteral) !== false
      );
    },
    (negated) =>
      bloomField && equalityTest(op, negated) ? [bloomField.id] : [],
  );
}

function bindBinaryExpression(
  predicate: BinaryPredicate,
  bind: BindValue,
  onFloatPromotion?: () => void,
): BoundPredicate {
  const { op } = predicate;
  const [left, right] = bindPair(bind, predicate.left, predicate.right);
  const type = alignedType(left.type, right.type, onFloatPromotion);
  if (typeof type !== 'string' ||
    (!hasBounds(type) && !isVectorType(type)) ||
    (isVectorType(type) && op !== 'eq' && op !== 'neq')) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Cannot compare Iceberg expression values',
    );
  }
  if (predicate.left.type === 'literal') {
    checkedConstant(left, 'Comparison');
  }
  if (predicate.right.type === 'literal') {
    checkedConstant(right, 'Comparison');
  }
  if (op === 'starts-with' || op === 'not-starts-with') {
    return bindExpressionPrefix(predicate, left, right, type);
  }
  return bindExpressionComparison(predicate, left, right, type, op);
}

function bindExpressionSet(
  predicate: SetPredicate,
  child: BoundValue,
  bind: BindValue,
  onFloatPromotion?: () => void,
): BoundPredicate {
  const childType = child.type;
  if (typeof childType !== 'string' || !isComparablePrimitive(childType)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Set predicate requires a comparable expression',
    );
  }
  const declaredType = predicate.values.find(
    (value) => value['data-type'] !== undefined,
  )?.['data-type'];
  const literals = predicate.values.map((value) =>
    bind(value, declaredType ?? childType),
  );
  const setType = literals[0]?.type ?? childType;
  const type = alignedType(childType, setType, onFloatPromotion);
  const values = literals.map((literal) => {
    if (!sameIcebergType(literal.type, setType)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Iceberg expression set requires one literal type',
      );
    }
    return ownedLiteral(
      promoteValue(
        checkedConstant(literal, 'Set predicate'),
        literal.type,
        type,
      ),
    );
  });
  const bloomField = type === childType ? child.field : undefined;
  const contains = child.decimalCoefficient
    ? coefficientSet(type, values) : bindIn(type, values);
  return expressionFilter(
    [child],
    (row) => {
      const value = child.decimalCoefficient
        ? child.decimalCoefficient(row) : evaluateAs(child, type, row);
      return value != null && !Number.isNaN(value) && contains(value);
    },
    (file, negated = false) => {
      if (file.recordCount === 0n) {
        return false;
      }
      const range = metricRange(file, predicate.child, child, type);
      if (!range) {
        return true;
      }
      const matches = (literal: unknown) =>
        rangesMightMatch(
          type,
          'eq',
          range,
          {
            ordinary: true,
            nulls: false,
            nans: false,
            lower: literal,
            upper: literal,
          },
          negated,
        ) &&
        (negated ||
          !bloomField ||
          file.mightContain?.(bloomField.id, type, literal) !== false);
      return negated ? values.every(matches) : values.some(matches);
    },
    (negated) =>
      bloomField && !negated && values.length ? [bloomField.id] : [],
  );
}

function bindSpecialExpression(
  expression: ValueExpression,
  op: Special,
  child: BoundValue,
): BoundPredicate {
  const { type } = child;
  if (
    (op === 'is-nan' || op === 'not-nan') &&
    type !== 'float' &&
    type !== 'double'
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'NaN predicate requires a floating-point expression',
    );
  }
  if (type === 'unknown' && expression.type === 'reference') {
    return bindNullPredicate(child.fieldIds, op);
  }
  const matches = (value: unknown) => testSpecial(value, op);
  return expressionFilter(
    [child],
    (row) => matches(child.evaluate(row)),
    (file, negated = false) => {
      if (file.recordCount === 0n) {
        return false;
      }
      const field = statsMetricsField(file, child.field, child.statsKey);
      let kinds: ValueKinds | undefined;
      if (field) {
        kinds = valueKinds(file, field, type === 'float' || type === 'double');
      } else if (child.variant && typeof type === 'string') {
        kinds = metricRange(file, expression, child, type);
      } else {
        kinds = undefined;
      }
      return !kinds || mayMatchKind(kinds, matches, negated);
    },
  );
}

export function bindExpressionPredicate(
  predicate: ExpressionPredicate,
  bind: BindValue,
  onFloatPromotion?: () => void,
): BoundPredicate {
  if ('left' in predicate) {
    return bindBinaryExpression(predicate, bind, onFloatPromotion);
  }
  const child = bind(predicate.child);
  return predicate.op === 'in'
    ? bindExpressionSet(predicate, child, bind, onFloatPromotion)
    : bindSpecialExpression(predicate.child, predicate.op, child);
}
