import { equalityKeyIndex } from '../../deletes/equality-key-index.js';
import { decimalParts } from '../../metadata/schema/schema.js';
import { string } from '../../metadata/schema/values.js';
import type { Primitive } from '../../metadata/index.js';
import { compareValues } from '../../metrics/bounds-values.js';
import { decimalValue, floorDivide, primitiveValue }
  from '../../values/index.js';
import { isVectorType } from '../../metadata/schema/vector.js';
import { vectorsEqual } from '../../values/vector.js';
import { IcebergError } from '../../errors.js';
import type { BoundPredicate, Comparison, Special } from './types.js';

export function ownedLiteral(value: unknown): unknown {
  return value instanceof Uint8Array ? Uint8Array.from(value) : value;
}

// A valid source can truncate below its declared minimum. Keep the result
// unscaled so only the source and the predicate literals need to fit.
export function truncatedCoefficient(
  value: bigint | null, width: bigint,
): bigint | null {
  return value === null ? null : floorDivide(value, width) * width;
}

export function coefficientSet(type: Primitive, literals: readonly unknown[]) {
  const members = new Set(literals.map((value) => decimalValue(type, value)));
  return (value: unknown) => typeof value === 'bigint' && members.has(value);
}

export function compareExpressionValues(
  type: Primitive,
  op: Comparison,
  left: unknown,
  right: unknown,
  compare = compareValues,
): boolean {
  if (
    left == null || right == null || Number.isNaN(left) || Number.isNaN(right)
  ) {
    const same =
      (left == null && right == null) ||
      (Number.isNaN(left) && Number.isNaN(right));
    return same ? testComparison(op, 0) : op === 'neq';
  }
  if (isVectorType(type)) {
    if (op !== 'eq' && op !== 'neq') {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Vectors only support equality',
      );
    }
    return vectorsEqual(type, left, right) === (op === 'eq');
  }
  return testComparison(op, compare(type, left, right));
}

export function sortBoundValues(
  type: Primitive,
  values: readonly unknown[],
): unknown[] {
  return values
    .filter((value) => !(typeof value === 'number' && Number.isNaN(value)))
    .sort((left, right) => compareValues(type, left, right));
}

export function sortedValueStart(
  type: Primitive,
  values: readonly unknown[],
  lower: unknown | undefined,
): number {
  if (lower === undefined) {
    return 0;
  }
  let start = 0;
  let end = values.length;
  while (start < end) {
    const middle = (start + end) >>> 1;
    const value = values[middle];
    if (value === undefined) {
      return start;
    }
    if (compareValues(type, value, lower) < 0) {
      start = middle + 1;
    } else {
      end = middle;
    }
  }
  return start;
}

export function sortedValueInRange(
  type: Primitive,
  values: readonly unknown[],
  lower: unknown | undefined,
  upper: unknown | undefined,
): boolean {
  const value = values[sortedValueStart(type, values, lower)];
  return value !== undefined &&
    (upper === undefined || compareValues(type, value, upper) <= 0);
}

export function bindIn(
  type: Primitive,
  values: readonly unknown[],
): (value: unknown) => boolean {
  if (values.length === 0) {
    return () => false;
  }
  if (isVectorType(type)) {
    return (value) => values.some((item) => vectorsEqual(type, value, item));
  }
  if (type === 'uuid') {
    // Column and expression literals are already canonical at binding time.
    const members = new Set(values);
    return (value) => members.has(primitiveValue(type, value));
  }
  if (type === 'float' || type === 'double') {
    const negativeZero = Symbol('negative zero');
    const key = (value: unknown) => Object.is(value, -0) ? negativeZero : value;
    const members = new Set(values.map(key));
    return (value) => members.has(key(value));
  }
  if (values.length < 8) {
    if (type === 'string') {
      const members = new Set(
        values.map((value) => string(value, type).toWellFormed()),
      );
      return (value) => members.has(string(value, type).toWellFormed());
    }
    return (value) =>
      values.some((item) => compareValues(type, value, item) === 0);
  }

  let keyType = type;
  let key = (value: unknown): unknown => value;
  switch (type) {
    case 'int':
    case 'date':
      key = (value) => {
        if (typeof value === 'bigint') {
          return Number(value);
        }
        if (value === 0) {
          return 0;
        }
        return value;
      };
      break;
    case 'long':
    case 'time':
    case 'timestamp':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns':
      key = (value) => (typeof value === 'number' ? BigInt(value) : value);
      break;
    default:
      if (decimalParts(type)) {
        keyType = 'long';
        key = (value) => decimalValue(type, value);
      }
  }
  const { add, has } = equalityKeyIndex([keyType]).bind([key]);
  for (const value of values) {
    add(value);
  }
  return has;
}

// Bind once per scan. V8 12.4 can miscompile an inlined operator switch
// in a hot row loop and silently skip matching records.
export const comparisonTests: Readonly<
  Record<Comparison, (order: number) => boolean>
> = {
  eq: (order) => order === 0,
  neq: (order) => order !== 0,
  lt: (order) => order < 0,
  lte: (order) => order <= 0,
  gt: (order) => order > 0,
  gte: (order) => order >= 0,
};

export function testComparison(op: Comparison, compare: number): boolean {
  return comparisonTests[op](compare);
}

export function equalityTest(op: Comparison, negated = false): boolean {
  return negated ? op === 'neq' : op === 'eq';
}

export const complement: Record<Comparison, Comparison> = {
  eq: 'neq',
  neq: 'eq',
  lt: 'gte',
  lte: 'gt',
  gt: 'lte',
  gte: 'lt',
};

export function boundsMightMatch(
  op: Comparison,
  lower: number | undefined,
  upper: number | undefined,
): boolean {
  switch (op) {
    case 'eq':
      return (
        (lower === undefined || lower <= 0) &&
        (upper === undefined || upper >= 0)
      );
    case 'neq':
      return lower !== 0 || upper !== 0;
    case 'lt':
      return lower === undefined || lower < 0;
    case 'lte':
      return lower === undefined || lower <= 0;
    case 'gt':
      return upper === undefined || upper > 0;
    case 'gte':
      return upper === undefined || upper >= 0;
  }
}

export function testSpecial(value: unknown, op: Special): boolean {
  switch (op) {
    case 'is-null':
      return value == null;
    case 'not-null':
      return value != null;
    case 'is-nan':
      return Number.isNaN(value);
    case 'not-nan':
      return !Number.isNaN(value);
  }
}

export function bindNullPredicate(
  fieldIds: ReadonlySet<number>,
  op: Special,
): BoundPredicate {
  const matches = testSpecial(null, op);
  const evaluate = () => matches;
  return {
    fieldIds,
    evaluate,
    bindColumns: () => evaluate,
    mightMatch: (file, negated = false) =>
      file.recordCount > 0n && matches !== negated,
    allMatch: (_file, negated = false) => matches !== negated,
    project: (_spec, _types, negated = false) => () => matches !== negated,
  };
}
