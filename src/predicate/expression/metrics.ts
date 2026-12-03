import { compareValues, decodeMetricBounds, hasBounds }
  from '../../metrics/bounds-values.js';
import type { Primitive } from '../../metadata/index.js';
import { variantRange } from '../../variant/bounds.js';
import { boundsMightMatch, complement, testComparison } from './comparison.js';
import { statsMetricsField, valueKinds } from '../statistics.js';
import type {
  BoundValue, Comparison, PredicateMetrics, ValueExpression, ValueKinds,
  ValueRange,
} from './types.js';
import { evaluateAs, promoteValue } from './value-types.js';

export function metricRange(
  file: PredicateMetrics,
  expression: ValueExpression,
  value: BoundValue & { variant: NonNullable<BoundValue['variant']> },
  type: Primitive,
): ValueRange;
export function metricRange(
  file: PredicateMetrics,
  expression: ValueExpression,
  value: BoundValue,
  type: Primitive,
): ValueRange | undefined;
export function metricRange(
  file: PredicateMetrics,
  expression: ValueExpression,
  value: BoundValue,
  type: Primitive,
): ValueRange | undefined {
  if (expression.type === 'literal') {
    const literal = evaluateAs(value, type, {});
    return {
      ordinary: true,
      nulls: false,
      nans: false,
      lower: literal,
      upper: literal,
    };
  }
  const from = value.type;
  if (value.variant && typeof from === 'string') {
    const { id, path } = value.variant;
    const unknown: ValueKinds = {
      ordinary: true,
      nulls: true,
      nans: from === 'float' || from === 'double',
    };
    try {
      const {
        lower: min,
        upper: max,
        ...kinds
      } = file.variantFieldRange?.(value.variant, from) ?? {
        ...unknown,
        ...variantRange(
          file.lowerBounds?.get(id),
          file.upperBounds?.get(id),
          path,
          from,
        ),
      };
      const lower = promoteValue(min, from, type);
      const upper = promoteValue(max, from, type);
      if (
        lower !== undefined &&
        upper !== undefined &&
        compareValues(type, lower, upper) > 0
      ) {
        return unknown;
      }
      return { ...kinds, lower, upper };
    } catch {
      return unknown;
    }
  }
  const field = statsMetricsField(file, value.field, value.statsKey);
  if (!field || typeof from !== 'string' || !hasBounds(from)) {
    return;
  }
  const { id } = field;
  const kinds = valueKinds(file, field, from === 'float' || from === 'double');
  try {
    const [min, max] = decodeMetricBounds(
      from, file.lowerBounds?.get(id), file.upperBounds?.get(id),
    );
    const lower = promoteValue(min, from, type);
    const upper = promoteValue(max, from, type);
    if (
      lower !== undefined &&
      upper !== undefined &&
      compareValues(type, lower, upper) > 0
    ) {
      return kinds;
    }
    return { ...kinds, lower, upper };
  } catch {
    return kinds;
  }
}

export function rangesMightMatch(
  type: Primitive,
  op: Comparison,
  a: ValueRange,
  b: ValueRange,
  negated: boolean,
): boolean {
  if (a.nulls && b.nulls && testComparison(op, 0) !== negated) {
    return true;
  }
  if (a.nans && b.nans && testComparison(op, 0) !== negated) {
    return true;
  }
  if (
    (op === 'neq') !== negated &&
    ((a.nulls && (b.nans || b.ordinary)) ||
      (b.nulls && (a.nans || a.ordinary)) ||
      (a.nans && b.ordinary) ||
      (b.nans && a.ordinary))
  ) {
    return true;
  }
  if (!a.ordinary || !b.ordinary) {
    return false;
  }
  const lower =
    a.lower === undefined || b.upper === undefined
      ? undefined
      : compareValues(type, a.lower, b.upper);
  const upper =
    a.upper === undefined || b.lower === undefined
      ? undefined
      : compareValues(type, a.upper, b.lower);
  return boundsMightMatch(negated ? complement[op] : op, lower, upper);
}
