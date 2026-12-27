import { compareValues, decodeSingleValue } from '../metrics/bounds-values.js';
import type { IcebergType } from '../metadata/index.js';
import { partitionParameter } from '../values/index.js';
import type {
  MetricsField, PredicateMetrics, ValueKinds,
} from './expression/types.js';

export function statsTransformKey(
  id: number,
  sourceType: IcebergType,
  transform: string,
): string | undefined {
  const parameter = partitionParameter(transform);
  if (
    typeof sourceType !== 'string' ||
    !parameter ||
    parameter.kind === 'void'
  ) {
    return;
  }
  if (
    parameter.kind === 'bucket' &&
    (sourceType === 'timestamp' || sourceType === 'timestamp_ns')
  ) {
    return;
  }
  // Old int rows can still have stats after promotion, and truncation can wrap
  // at INT_MIN.
  if (
    parameter.kind === 'truncate' &&
    sourceType === 'long' &&
    2147483648 % parameter.width !== 0
  ) {
    return;
  }
  return JSON.stringify([id, sourceType, parameter]);
}

export function valueKinds(
  file: PredicateMetrics,
  { id, nullableParent }: MetricsField,
  floating: boolean,
): ValueKinds {
  if (file.tightStats === false) {
    return { nulls: true, nans: floating, ordinary: true };
  }
  const nulls = file.nullCounts?.get(id);
  const nans = floating ? file.nanCounts?.get(id) : 0n;
  return {
    nulls:
      nulls !== 0n ||
      (nullableParent && file.valueCounts?.get(id) !== file.recordCount),
    nans: nulls !== file.recordCount && nans !== 0n,
    ordinary: (nulls ?? 0n) + (nans ?? 0n) < file.recordCount,
  };
}

export function mayMatchKind(
  kinds: ValueKinds,
  matches: (value: unknown) => boolean,
  negated: boolean,
): boolean {
  return (
    (kinds.nulls && matches(null) === !negated) ||
    (kinds.nans && matches(NaN) === !negated) ||
    (kinds.ordinary && matches(1) === !negated)
  );
}

export function statsMetricsField(
  file: PredicateMetrics,
  field: MetricsField | undefined,
  key: string | undefined,
): MetricsField | undefined {
  if (!file.statsFieldId || key === undefined) {
    return field;
  }
  if (
    field &&
    (file.valueCounts?.has(field.id) ||
      file.lowerBounds?.has(field.id) ||
      file.upperBounds?.has(field.id))
  ) {
    return field;
  }
  const id = file.statsFieldId(key);
  return id === undefined ? field : { id, nullableParent: false };
}

export function prefixMightMatch(
  file: PredicateMetrics,
  field: MetricsField,
  prefix: string,
  matchesPrefix: boolean,
  nullMatches: boolean,
): boolean {
  if (file.recordCount === 0n) {
    return false;
  }
  const kinds = valueKinds(file, field, false);
  if (nullMatches && kinds.nulls) {
    return true;
  }
  if (!kinds.ordinary) {
    return false;
  }
  try {
    const { id } = field;
    const lower = file.lowerBounds?.get(id);
    const upper = file.upperBounds?.get(id);
    const min = lower && decodeSingleValue('string', lower);
    const max = upper && decodeSingleValue('string', upper);
    return prefixBoundsMightMatch(min, max, prefix, matchesPrefix);
  } catch {
    return true;
  }
}

export function prefixBoundsMightMatch(
  min: string | undefined,
  max: string | undefined,
  prefix: string,
  matchesPrefix: boolean,
): boolean {
  if (min !== undefined && max !== undefined &&
      compareValues('string', min, max) > 0) {
    return true;
  }
  if (!matchesPrefix) {
    return !min?.startsWith(prefix) || !max?.startsWith(prefix);
  }
  if (max !== undefined && compareValues('string', max, prefix) < 0) {
    return false;
  }
  return min === undefined || min.startsWith(prefix) ||
    compareValues('string', min, prefix) <= 0;
}
