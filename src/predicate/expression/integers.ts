import { decodeSingleValue } from '../../metrics/bounds-values.js';
import { denseIntegerLookup } from '../../values/index.js';
import type {
  BoundPredicate, Comparison, IntegerMembership, IntegerRange,
  PredicateMetrics,
} from './types.js';

export function bindIntegerComparison(
  op: Comparison,
  literal: number | bigint,
): (value: number | bigint) => boolean {
  switch (op) {
    case 'eq':
      return (value) => value === literal;
    case 'neq':
      return (value) => value !== literal;
    case 'lt':
      return (value) => value < literal;
    case 'lte':
      return (value) => value <= literal;
    case 'gt':
      return (value) => value > literal;
    case 'gte':
      return (value) => value >= literal;
  }
}

export function intersectIntegerRanges(
  operands: readonly BoundPredicate[],
): IntegerRange | undefined {
  const first = operands[0]?.integerRange;
  if (!first) {
    return;
  }
  let { lower, upper } = first;
  for (const { integerRange } of operands) {
    if (integerRange?.id !== first.id) {
      return;
    }
    lower = Math.max(lower, integerRange.lower);
    upper = Math.min(upper, integerRange.upper);
  }
  return { id: first.id, lower, upper };
}

export function unionIntegerPoints(
  operands: readonly BoundPredicate[],
): IntegerMembership | undefined {
  const id = operands[0]?.integerRange?.id;
  if (id === undefined) {
    return;
  }
  const members = new Set<number>();
  for (const { integerRange } of operands) {
    if (
      integerRange?.id !== id ||
      integerRange.upper !== integerRange.lower + 1
    ) {
      return;
    }
    members.add(integerRange.lower);
  }
  return {
    id,
    members: denseIntegerLookup(members),
    negated: false,
    ...smallIntegerPoints(members),
  };
}

export function smallIntegerPoints(
  values: ReadonlySet<number> | undefined,
): Pick<IntegerMembership, 'points'> {
  if (!values || values.size > 2) {
    return {};
  }
  const [first, second] = values;
  return first === undefined ? {} : { points: [first, second ?? first] };
}

export function integerComparisonRange(
  id: number,
  op: Comparison,
  value: number,
): IntegerRange | undefined {
  const min = -0x80000000;
  const maxExclusive = 0x80000000;
  switch (op) {
    case 'eq':
      return { id, lower: value, upper: value + 1 };
    case 'lt':
      return { id, lower: min, upper: value };
    case 'lte':
      return { id, lower: min, upper: value + 1 };
    case 'gt':
      return { id, lower: value + 1, upper: maxExclusive };
    case 'gte':
      return { id, lower: value, upper: maxExclusive };
  }
}

export function bindIntegerSetBounds(
  id: number,
  type: 'int' | 'long',
  members: ReadonlySet<number | bigint>,
): (file: PredicateMetrics, negated: boolean) => boolean {
  const sorted = [...members].sort((a, b) => {
    if (a < b) {
      return -1;
    }
    if (a > b) {
      return 1;
    }
    return 0;
  });
  return (file, negated) => {
    const lower = file.lowerBounds?.get(id);
    const upper = file.upperBounds?.get(id);
    const min =
      lower === undefined ? -Infinity : decodeSingleValue(type, lower);
    const max = upper === undefined ? Infinity : decodeSingleValue(type, upper);
    if (min > max) {
      return true;
    }
    if (negated) {
      return min !== max || !members.has(min);
    }

    // Only literals in the bounds need a Bloom or dictionary lookup.
    let start = 0;
    let end = sorted.length;
    while (start < end) {
      const middle = (start + end) >>> 1;
      const value = sorted[middle];
      if (value === undefined) {
        return true;
      }
      if (value < min) {
        start = middle + 1;
      } else {
        end = middle;
      }
    }
    for (; start < sorted.length; start++) {
      const value = sorted[start];
      if (value === undefined) {
        return true;
      }
      if (value > max) {
        break;
      }
      if (file.mightContain?.(id, type, value) !== false) {
        return true;
      }
    }
    return false;
  };
}

export function isNumeric(value: unknown): value is number | bigint {
  return typeof value === 'number' || typeof value === 'bigint';
}
