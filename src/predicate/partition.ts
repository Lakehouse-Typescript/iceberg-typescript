import type { PartitionSummary } from '../manifests/index.js';
import type { Field, Primitive } from '../metadata/index.js';
import {
  compareValues, decodeMetricBounds, decodeSingleValue, hasBounds,
}
  from '../metrics/bounds-values.js';
import {
  microsecondHourBounds, partitionSourceBounds,
} from '../metrics/partition-bounds.js';
import {
  applyTransform, partitionParameter, transformType,
} from '../values/index.js';
import { overflowedJavaIntTruncate } from '../values/partition.js';
import {
  bindIn, boundsMightMatch, complement, testComparison, testSpecial,
} from './comparison.js';
import type { BoundPredicate, PartitionFilter, PartitionTest, Special }
  from './types.js';
import { prefixBoundsMightMatch } from './statistics.js';

const opposite: Record<Special, Special> = {
  'is-null': 'not-null',
  'not-null': 'is-null',
  'is-nan': 'not-nan',
  'not-nan': 'is-nan',
};

export function projectPrefix(
  field: Field,
  prefix: string,
  startsWith: boolean,
): BoundPredicate['project'] {
  const characters = Array.from(prefix);
  return (spec, changedTypes, negated = false, canProjectAfterPromotion) => {
    const positive = startsWith !== negated;
    const filters: PartitionFilter[] = [];
    for (const [index, fieldSpec] of spec.fields.entries()) {
      const { name, transform } = fieldSpec;
      if (
        fieldSpec['source-id'] !== field.id ||
        (changedTypes.has(field.id) &&
          !canProjectAfterPromotion?.(field, transform, spec['spec-id']))
      ) {
        continue;
      }
      const parameter = partitionParameter(transform);
      if (parameter?.kind !== 'identity' && parameter?.kind !== 'truncate') {
        continue;
      }
      const tooLong = parameter.kind === 'truncate' &&
        characters.length > parameter.width;
      if (!positive && tooLong) {
        continue;
      }
      const projected = tooLong && parameter.kind === 'truncate'
        ? characters.slice(0, parameter.width).join('') : prefix;
      filters.push((values) => {
        if (!Array.isArray(values)) {
          const value = values[name];
          if (typeof value === 'string' && Object.hasOwn(values, name)) {
            return value.startsWith(projected) === positive;
          }
          return value !== null || !positive;
        }
        const summary = values[index];
        if (!summary || (summary.containsNull && !positive)) {
          return true;
        }
        const { lowerBound, upperBound } = summary;
        if (lowerBound === null && upperBound === null &&
          summary.containsNull) {
          return false;
        }
        try {
          const min = lowerBound === null
            ? undefined : decodeSingleValue('string', lowerBound);
          const max = upperBound === null
            ? undefined : decodeSingleValue('string', upperBound);
          return prefixBoundsMightMatch(min, max, projected, positive);
        } catch {
          return true;
        }
      });
    }
    return (values) => filters.every((filter) => filter(values));
  };
}

function negateTest(test: PartitionTest): PartitionTest {
  return 'literals' in test ? {
    ...test,
    op: complement[test.op],
    matchesNull: !test.matchesNull,
    matchesNaN: !test.matchesNaN,
  } : { op: opposite[test.op] };
}

function projectTest(
  test: PartitionTest,
  type: Primitive,
  transform: string,
): PartitionTest | undefined {
  if (transform === 'void') {
    return;
  }
  if (transform === 'identity') {
    return test;
  }
  if (!('literals' in test)) {
    return test.op === 'is-null' || test.op === 'not-null' ? test : undefined;
  }
  const { op, literals } = test;
  const temporal = ['year', 'month', 'day', 'hour'].includes(transform);
  const microsecondHour = transform === 'hour' && !type.endsWith('_ns');
  const prefix =
    transform.startsWith('truncate[') &&
    (type === 'string' || type === 'binary');
  // Integer truncation and Java's hour transform on microsecond timestamps can
  // wrap.
  const monotone =
    prefix || (temporal && !microsecondHour);
  if (op === 'neq' || (op !== 'eq' && !monotone)) {
    return;
  }
  let projectedOp: PartitionTest['op'];
  if (op === 'lt') {
    projectedOp = 'lte';
  } else if (op === 'gt') {
    projectedOp = 'gte';
  } else {
    projectedOp = op;
  }
  const legacyTime = temporal && !(type === 'date' && transform === 'day');
  const intTransform =
    type === 'int' ? partitionParameter(transform) : undefined;
  return {
    ...test,
    op: projectedOp,
    literals: literals.flatMap((literal) => {
      const value = applyTransform(transform, type, literal);
      if (intTransform?.kind === 'truncate' && typeof literal === 'number') {
        const java = overflowedJavaIntTruncate(literal, intTransform.width);
        return java === undefined ? [value] : [value, java];
      }
      // Iceberg 0.10.0 and earlier could write a negative time partition one
      // unit too high.
      const negative = microsecondHour
        ? typeof literal === 'bigint' && literal < 0n
        : typeof value === 'number' && value < 0;
      if (legacyTime && typeof value === 'number' && negative) {
        // Other Java versions could place the last tick of a period's first
        // second in the previous partition.
        if (projectedOp === 'eq') {
          if (microsecondHour) {
            return [(value - 1) | 0, value, (value + 1) | 0];
          }
          return [value - 1, value, value + 1];
        }
        if (projectedOp === 'gte') {
          return [value - 1];
        }
        return [value + 1];
      }
      return [value];
    }),
  };
}

function summaryMightMatch(
  type: Primitive,
  test: PartitionTest,
  summary: PartitionSummary,
): boolean {
  const { lowerBound, upperBound, containsNull, containsNaN } = summary;
  if (
    (lowerBound === null) !== (upperBound === null) ||
    (lowerBound === null && !containsNull && containsNaN !== true)
  ) {
    return true;
  }
  const mayHaveNaN =
    (type === 'float' || type === 'double') && containsNaN !== false;
  const hasOrdinaryValues = lowerBound !== null;
  if (!('literals' in test)) {
    switch (test.op) {
      case 'is-null':
        return containsNull;
      case 'not-null':
        return hasOrdinaryValues || mayHaveNaN;
      case 'is-nan':
        return mayHaveNaN;
      case 'not-nan':
        return containsNull || hasOrdinaryValues;
    }
  }
  const [lower, upper] = decodeMetricBounds(type, lowerBound, upperBound);
  if ((containsNull && test.matchesNull) || (mayHaveNaN && test.matchesNaN)) {
    return true;
  }
  return hasOrdinaryValues && test.literals.some((literal) =>
    boundsMightMatch(
      test.op,
      lower === undefined
        ? undefined
        : compareValues(type, lower, literal),
      upper === undefined
        ? undefined
        : compareValues(type, upper, literal),
    ),
  );
}

function sourcePartitionFilter(
  type: Primitive,
  transform: string,
  test: PartitionTest,
): ((value: unknown, upper?: number) => boolean) | undefined {
  if (!('literals' in test) || test.op === 'eq') {
    return;
  }
  const parameter = partitionParameter(transform);
  if (!parameter || ['bucket', 'void', 'identity'].includes(parameter.kind)) {
    return;
  }
  const { op, literals } = test;
  let last: unknown;
  let lastUpper: number | undefined;
  let matched = false;
  return (value, upper) => {
    if (value == null) {
      return test.matchesNull;
    }
    if (value === last && upper === lastUpper) {
      return matched;
    }
    const bounds = upper === undefined
      ? partitionSourceBounds(type, parameter, value)
      : typeof value === 'number' && microsecondHourBounds(value, upper);
    matched =
      !bounds ||
      literals.some((literal) =>
        boundsMightMatch(
          op,
          compareValues(type, bounds.lower, literal),
          bounds.upper === undefined
            ? undefined
            : compareValues(type, bounds.upper, literal),
        ),
      );
    last = value;
    lastUpper = upper;
    return matched;
  };
}

export function projectField(
  field: Field,
  original: PartitionTest,
): BoundPredicate['project'] {
  return (spec, changedTypes, negated = false, canProjectAfterPromotion) => {
    const type = field.type;
    const promoted = changedTypes.has(field.id);
    if (typeof type !== 'string' || (promoted && !canProjectAfterPromotion)) {
      return () => true;
    }
    const multiple = negated && 'literals' in original &&
      original.literals.length !== 1;
    const test = negated ? negateTest(original) : original;
    const filters: PartitionFilter[] = [];
    for (const [index, partition] of spec.fields.entries()) {
      if (partition['source-id'] !== field.id) {
        continue;
      }
      const { name, transform } = partition;
      if (
        promoted &&
        !canProjectAfterPromotion?.(field, transform, spec['spec-id'])
      ) {
        continue;
      }
      if (multiple) {
        if (
          transform === 'identity' &&
          hasBounds(type) &&
          original.op === 'eq' &&
          original.literals.length
        ) {
          filters.push(notInPartition(type, original.literals, name, index));
        }
        continue;
      }
      try {
        const resultType = transformType(transform, type);
        if (!hasBounds(resultType)) {
          continue;
        }
        const projected = projectTest(test, type, transform);
        const source = sourcePartitionFilter(type, transform, test);
        const microsecondHour =
          transform === 'hour' &&
          (type === 'timestamp' || type === 'timestamptz');
        if (!projected && !source) {
          continue;
        }
        filters.push((values) => {
          try {
            if (Array.isArray(values)) {
              const summary = values[index];
              if (!summary) {
                return true;
              }
              if (projected) {
                return summaryMightMatch(resultType, projected, summary);
              }
              const { lowerBound, upperBound, containsNull } = summary;
              if (
                !source ||
                (containsNull && 'literals' in test && test.matchesNull)
              ) {
                return true;
              }
              if (lowerBound === null || upperBound === null) {
                return (
                  lowerBound !== null || upperBound !== null || !containsNull
                );
              }
              if (microsecondHour) {
                return source(
                  Number(decodeSingleValue('int', lowerBound)),
                  Number(decodeSingleValue('int', upperBound)),
                );
              }
              const lower = decodeSingleValue(resultType, lowerBound);
              const upper = decodeSingleValue(resultType, upperBound);
              return compareValues(resultType, lower, upper) !== 0 ||
                source(lower);
            }
            if (!Object.hasOwn(values, name)) {
              return true;
            }
            const value = values[name];
            if (projected) {
              if (!('literals' in projected)) {
                return testSpecial(value, projected.op);
              }
              if (value == null) {
                return projected.matchesNull;
              }
              if (Number.isNaN(value)) {
                return projected.matchesNaN;
              }
              if (
                !projected.literals.some((literal) =>
                  testComparison(
                    projected.op,
                    compareValues(resultType, value, literal),
                  ),
                )
              ) {
                return false;
              }
            }
            return source?.(value) ?? true;
          } catch {
            return true;
          }
        });
      } catch {
        // An unknown transform or an unrepresentable literal supplies no
        // partition constraint.
      }
    }
    return (values) => filters.every((filter) => filter(values));
  };
}

function notInPartition(
  type: Primitive,
  literals: readonly unknown[],
  name: string,
  index: number,
): PartitionFilter {
  const contains = bindIn(type, literals);
  const floating = type === 'float' || type === 'double';
  return (values) => {
    try {
      if (!Array.isArray(values)) {
        const value = values[name];
        return value == null || Number.isNaN(value) || !contains(value);
      }
      const summary = values[index];
      if (
        !summary ||
        summary.containsNull ||
        (floating && summary.containsNaN !== false) ||
        summary.lowerBound === null ||
        summary.upperBound === null
      ) {
        return true;
      }
      const [lower, upper] = decodeMetricBounds(
        type, summary.lowerBound, summary.upperBound,
      );
      return (
        lower === undefined ||
        upper === undefined ||
        compareValues(type, lower, upper) !== 0 ||
        !contains(lower)
      );
    } catch {
      return true;
    }
  };
}
