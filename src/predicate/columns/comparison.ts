import { IcebergError } from '../../errors.js';
import { decimalParts } from '../../metadata/schema/schema.js';
import { isVectorType } from '../../metadata/schema/vector.js';
import { vectorValue, vectorsEqual } from '../../values/vector.js';
import { string } from '../../metadata/schema/values.js';
import type { Primitive } from '../../metadata/index.js';
import {
  compareCanonicalUuids, compareIntegers, compareValues, decodeMetricBounds,
  hasBounds,
} from '../../metrics/bounds-values.js';
import {
  decimalValue, denseIntegerLookup, primitiveValue,
} from '../../values/index.js';
import { parseTimestampFilterValue } from '../../values/temporal.js';
import type { BoundColumn } from './index.js';
import {
  bindIn, boundsMightMatch, coefficientSet, comparisonTests, complement,
  equalityTest, ownedLiteral, sortBoundValues, sortedValueStart, testComparison,
} from '../expression/comparison.js';
import {
  bindIntegerComparison, bindIntegerSetBounds, integerComparisonRange,
  isNumeric, smallIntegerPoints,
} from '../expression/integers.js';
import {
  denseLookupSpanPerMember,
  maxDenseBitmapSpan,
  minimumDenseLookupMembers,
} from '../../values/lookup-limits.js';
import { valueKinds } from '../statistics.js';
import type {
  BoundPredicate, Comparison, ComparisonPredicate, Evaluate, PredicateMetrics,
} from '../expression/types.js';

type IntegerType = 'int' | 'long';
type IntegerLookup = Pick<ReadonlySet<number | bigint>, 'has'>;

const maxFiniteFloat = Math.fround(3.4028234663852886e38);

export function isOutsideFiniteFloatRange(value: unknown): value is number {
  return (
    typeof value === 'number' &&
    Number.isFinite(value) &&
    Math.abs(value) > maxFiniteFloat
  );
}

function bindColumnLiterals(
  primitive: Primitive,
  predicate: ComparisonPredicate,
  restResidual: boolean,
): readonly unknown[] {
  const check = (value: unknown): unknown => {
    if (value == null) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Use is-null for null predicate values',
      );
    }
    if (primitive === 'float' && isOutsideFiniteFloatRange(value)) {
      return value;
    }
    const literal = primitive.startsWith('timestamp')
      ? parseTimestampFilterValue(primitive, value)
      : primitiveValue(primitive, value);
    if (!restResidual && Number.isNaN(literal)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Use is-nan for NaN predicate values',
      );
    }
    return literal;
  };
  if (predicate.op === 'in') {
    return predicate.values.map((value) => ownedLiteral(check(value)));
  }
  return 'value' in predicate ? [check(predicate.value)] : [];
}

interface ColumnMembership {
  integerType?: IntegerType | undefined;
  dense?: ReadonlySet<number> | undefined;
  members?: ReadonlySet<number | bigint> | undefined;
  lookup?: IntegerLookup | undefined;
  contains?: Evaluate<unknown> | undefined;
}

function denseLongLookup(members: ReadonlySet<bigint>): IntegerLookup {
  if (members.size < minimumDenseLookupMembers) {
    return members;
  }
  let min = Infinity;
  let max = -Infinity;
  for (const member of members) {
    const number = Number(member);
    if (!Number.isSafeInteger(number)) {
      return members;
    }
    min = Math.min(min, number);
    max = Math.max(max, number);
  }
  const span = max - min + 1;
  if (
    span > Math.min(
      maxDenseBitmapSpan,
      denseLookupSpanPerMember * members.size,
    )
  ) {
    return members;
  }
  const bits = new Uint8Array(Math.ceil(span / 8));
  for (const member of members) {
    const offset = Number(member) - min;
    const byte = offset >>> 3;
    bits[byte] = (bits[byte] ?? 0) | (1 << (offset & 7));
  }
  return {
    has(value) {
      const number = Number(value);
      if (!Number.isSafeInteger(number) || number < min || number > max) {
        return false;
      }
      const offset = number - min;
      return ((bits[offset >>> 3] ?? 0) & (1 << (offset & 7))) !== 0;
    },
  };
}

function bindColumnMembership(
  primitive: Primitive,
  inSet: boolean,
  literals: readonly unknown[],
): ColumnMembership {
  const integerType =
    primitive === 'int' || primitive === 'long' ? primitive : undefined;
  const dense =
    inSet && integerType === 'int' && literals.length >= 8
      ? new Set(literals.filter((value) => typeof value === 'number'))
      : undefined;
  const longs = inSet && integerType === 'long' && literals.length >= 8
      ? new Set(literals.filter((value) => typeof value === 'bigint'))
      : undefined;
  const members = dense ?? longs;
  let lookup: IntegerLookup | undefined;
  if (dense) {
    lookup = denseIntegerLookup(dense);
  } else if (longs) {
    lookup = denseLongLookup(longs);
  }
  let contains: ((value: unknown) => boolean) | undefined;
  if (lookup) {
    contains = (value: unknown) => {
      let normalized: unknown;
      if (integerType === 'int' && typeof value === 'bigint') {
        normalized = Number(value);
      } else if (integerType === 'long' && typeof value === 'number') {
        normalized = BigInt(value);
      } else {
        normalized = value;
      }
      return isNumeric(normalized) && lookup.has(normalized);
    };
  } else if (inSet) {
    contains = bindIn(primitive, literals);
  } else {
    contains = undefined;
  }
  return { integerType, dense, members, lookup, contains };
}

function bindLiteralMatch(
  primitive: Primitive,
  op: Comparison,
  literals: readonly unknown[],
  contains: Evaluate<unknown> | undefined,
  unscaledDecimal: boolean,
): Evaluate<unknown> {
  if (contains) {
    return contains;
  }
  const test = comparisonTests[op];
  const first = literals[0];
  if (primitive === 'uuid' && typeof first === 'string') {
    return (raw) => test(compareCanonicalUuids(
      primitiveValue('uuid', raw), first,
    ));
  }
  if (primitive === 'string' && (op === 'eq' || op === 'neq') &&
      typeof first === 'string') {
    return (raw) =>
      (string(raw, primitive).toWellFormed() === first) === (op === 'eq');
  }
  if (literals.length === 1 && decimalParts(primitive)) {
    const bound = decimalValue(primitive, first);
    if (unscaledDecimal) {
      return (raw) => test(compareIntegers(primitive, raw, bound));
    }
    const recent = new Map<string, bigint>();
    return (raw) => {
      let value = typeof raw === 'string' ? recent.get(raw) : undefined;
      if (value === undefined) {
        value = decimalValue(primitive, raw);
        if (typeof raw === 'string' && recent.size < 128) {
          recent.set(raw, value);
        }
      }
      if (value === bound) {
        return test(0);
      }
      return test(value < bound ? -1 : 1);
    };
  }
  return (raw) => {
    for (const literal of literals) {
      if (test(compareValues(primitive, raw, literal))) {
        return true;
      }
    }
    return false;
  };
}

function integerColumnMatch(
  transform: string | undefined,
  { integerType, contains, lookup }: ColumnMembership,
  op: Comparison,
  literals: readonly unknown[],
  withNulls: (test: Evaluate<unknown>) => Evaluate<unknown>,
  canonicalDate: boolean,
): (() => Evaluate<unknown>) | undefined {
  const first = literals[0];
  if (transform !== undefined || (!integerType && !canonicalDate) ||
      !isNumeric(first)) {
    return;
  }
  let integerMatch: Evaluate<unknown> | undefined;
  return () => {
    if (integerMatch) {
      return integerMatch;
    }
    if (contains) {
      const set = lookup ?? new Set(literals);
      return (integerMatch = withNulls(
        (value) => isNumeric(value) && set.has(value),
      ));
    }
    // Parquet column values are already converted to the projected
    // Iceberg type.
    const test = bindIntegerComparison(op, first);
    return (integerMatch = withNulls(
      (value) => isNumeric(value) && test(value),
    ));
  };
}

function stringColumnMembership(
  id: number,
  mode: ComparisonPredicate['op'],
  literals: readonly unknown[],
): BoundPredicate['stringMembership'] {
  if ((mode === 'eq' || mode === 'in') && literals.length > 0) {
    return {
      id,
      members: new Set(literals.map((value) => string(value, 'string'))),
      key: JSON.stringify(literals),
    };
  }
}

function columnFastPaths(
  column: BoundColumn,
  primitive: Primitive,
  mode: ComparisonPredicate['op'],
  op: Comparison,
  literals: readonly unknown[],
  restResidual: boolean,
  { integerType, dense, lookup }: ColumnMembership,
): Pick<
  BoundPredicate,
  'plainComparison' | 'integerRange' | 'integerMembership' | 'stringMembership'
> {
  const { id, path, transform } = column;
  if (restResidual || transform !== undefined || path.length !== 1) {
    return {};
  }
  const first = literals[0];
  const plainComparison =
    primitive === 'int' || primitive === 'long' ||
    primitive === 'date' || primitive === 'string' ||
    primitive.startsWith('decimal(');
  const integerRange =
    (primitive === 'int' || primitive === 'date') && mode !== 'in' &&
      typeof first === 'number'
      ? integerComparisonRange(id, op, first)
      : undefined;
  const small =
    integerType === 'int' && mode === 'in' &&
    (literals.length === 1 || literals.length === 2)
      ? new Set(literals.filter((value) => typeof value === 'number'))
      : undefined;
  const integerLookup = lookup ?? small;
  const stringMembership =
    primitive === 'string'
      ? stringColumnMembership(id, mode, literals)
      : undefined;
  return {
    ...(plainComparison && { plainComparison: true }),
    ...(integerRange && { integerRange }),
    ...(stringMembership && { stringMembership }),
    ...(integerLookup && {
      integerMembership: {
        id,
        members: integerLookup,
        negated: false,
        ...smallIntegerPoints(small ?? dense),
      },
    }),
  };
}

interface ComparisonValues {
  op: Comparison;
  literals: readonly unknown[];
  matchesNull: boolean;
  matchesNaN: boolean;
}

function bindSetMetricBounds(
  id: number,
  type: Primitive,
  literals: readonly unknown[],
  contains: Evaluate<unknown>,
): (file: PredicateMetrics, negated: boolean) => boolean | undefined {
  const sorted = sortBoundValues(type, literals);
  return (file, negated) => {
    const lowerBytes = file.lowerBounds?.get(id);
    const upperBytes = file.upperBounds?.get(id);
    if (negated) {
      if (lowerBytes === undefined || upperBytes === undefined) {
        return true;
      }
      const [lower, upper] = decodeMetricBounds(type, lowerBytes, upperBytes);
      return lower === undefined || upper === undefined ||
        compareValues(type, lower, upper) !== 0 || !contains(lower);
    }
    if (lowerBytes === undefined && upperBytes === undefined) {
      return;
    }
    const [lower, upper] = decodeMetricBounds(type, lowerBytes, upperBytes);
    const start = sortedValueStart(type, sorted, lower);
    for (let index = start; index < sorted.length; index++) {
      const value = sorted[index];
      if (value === undefined) {
        return true;
      }
      if (upper !== undefined && compareValues(type, value, upper) > 0) {
        break;
      }
      if (file.mightContain?.(id, type, value) !== false) {
        return true;
      }
    }
    return false;
  };
}

function bindColumnBounds(
  column: BoundColumn,
  primitive: Primitive,
  { op, literals, matchesNull, matchesNaN }: ComparisonValues,
  { integerType, members, contains }: ColumnMembership,
): BoundPredicate['mightMatch'] {
  const { id, metricsField } = column;
  const integerSetBounds =
    integerType && members && bindIntegerSetBounds(id, integerType, members);
  const setMetricBounds = column.transform === undefined &&
      !integerSetBounds && contains && literals.length >= 8
    ? bindSetMetricBounds(id, primitive, literals, contains)
    : undefined;
  const floating = primitive === 'float' || primitive === 'double';
  return (file, negated = false) => {
    if (file.recordCount === 0n) {
      return false;
    }
    const field = metricsField(file);
    if (!field) {
      return true;
    }
    const id = field.id;
    const kinds = valueKinds(file, field, floating);
    if (
      (kinds.nulls && matchesNull !== negated) ||
      (kinds.nans && matchesNaN !== negated)
    ) {
      return true;
    }
    if (!kinds.ordinary) {
      return false;
    }
    if (integerSetBounds && id === column.id) {
      return integerSetBounds(file, negated);
    }
    if (setMetricBounds && id === column.id) {
      const match = setMetricBounds(file, negated);
      if (match !== undefined) {
        return match;
      }
    }
    let bounds: readonly [unknown, unknown] | undefined;
    const comparison = negated ? complement[op] : op;
    const matches = (literal: unknown) => {
      if (Number.isNaN(literal)) {
        return testComparison(comparison, -1);
      }
      const [lower, upper] = (bounds ??= decodeMetricBounds(
        primitive, file.lowerBounds?.get(id), file.upperBounds?.get(id),
      ));
      return (
        boundsMightMatch(
          comparison,
          lower === undefined
            ? undefined
            : compareValues(primitive, lower, literal),
          upper === undefined
            ? undefined
            : compareValues(primitive, upper, literal),
        ) &&
        (comparison !== 'eq' ||
          file.mightContain?.(id, primitive, literal) !== false)
      );
    };
    return negated ? literals.every(matches) : literals.some(matches);
  };
}

export function bindComparison(
  column: BoundColumn,
  predicate: ComparisonPredicate,
  restResidual: boolean,
): BoundPredicate {
  const { id, transform, type, name } = column;
  if (typeof type === 'string' && isVectorType(type)) {
    if (predicate.op !== 'eq' && predicate.op !== 'neq' &&
      predicate.op !== 'in') {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Vectors only support equality',
      );
    }
    const values = predicate.op === 'in' ? predicate.values : [predicate.value];
    const literals = values.map((value) => vectorValue(type, value));
    const negated = predicate.op === 'neq';
    return column.bind({
      fieldIds: new Set([id]),
      project: () => () => true,
      mightMatch: (file) => file.recordCount !== 0n,
    }, (value) => value == null ? negated
      : literals.some((literal) =>
          vectorsEqual(type, value, literal)) !== negated);
  }
  if (typeof type !== 'string' || !hasBounds(type)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Cannot compare filter column ${name}`,
    );
  }
  const primitive = type;
  const literals = bindColumnLiterals(primitive, predicate, restResidual);
  const membership = column.unscaledDecimal && predicate.op === 'in'
    ? { contains: coefficientSet(primitive, literals) }
    : bindColumnMembership(primitive, predicate.op === 'in', literals);
  const op = predicate.op === 'in' ? 'eq' : predicate.op;
  const matchesNull = restResidual
    ? literals.length > 0 && testComparison(op, -1)
    : op === 'neq';
  const floating = primitive === 'float' || primitive === 'double';
  const matchesNaN =
    floating &&
    (restResidual
      ? literals.some((literal) =>
          testComparison(op, compareValues(primitive, NaN, literal)),
        )
      : op === 'neq');
  const matches = bindLiteralMatch(
    primitive, op, literals, membership.contains, column.unscaledDecimal,
  );
  const withNulls =
    (test: Evaluate<unknown>): Evaluate<unknown> =>
    (raw) =>
      raw == null ? matchesNull : test(raw);
  const values = { op, literals, matchesNull, matchesNaN };
  return column.bind(
    {
      fieldIds: new Set([id]),
      ...columnFastPaths(
        column, primitive, predicate.op, op, literals, restResidual, membership,
      ),
      project: column.project(values),
      bloomFields: (negated) =>
        transform === undefined && literals.length && equalityTest(op, negated)
          ? [id]
          : [],
      mightMatch: bindColumnBounds(column, primitive, values, membership),
    },
    withNulls((value) => Number.isNaN(value) ? matchesNaN : matches(value)),
    integerColumnMatch(
      transform, membership, op, literals, withNulls, primitive === 'date',
    ),
  );
}
