import { geospatialType } from '../geospatial/index.js';
import {
  encodeGeospatialBound,
  GeospatialMetrics,
} from '../geospatial/metrics.js';
import type { Partition, PartitionSummary } from '../manifests/index.js';
import type { FormatVersion, Primitive } from '../metadata/index.js';
import { isVectorType } from '../metadata/schema/vector.js';
import {
  ambiguousUuidBounds, binary, primitiveValue,
} from '../values/index.js';
import { variantBoundsSummary } from '../variant/bounds.js';
import {
  compareValues,
  decodeSingleValue,
  encodeSingleValue,
  hasBounds,
  isFloatingBound,
} from './bounds-values.js';
import { defaultMetrics, truncateBound } from './truncation.js';

export interface ColumnMetrics {
  nulls: bigint;
  nans: bigint;
  lower: Uint8Array | null;
  upper: Uint8Array | null;
}

export interface ColumnSummary {
  add(value: unknown): void;
  merge?(metrics: ColumnMetrics): boolean;
  finish(): ColumnMetrics;
}

export function valueSummary(type: Primitive, bounds: boolean) {
  bounds = bounds && !isVectorType(type);
  let nulls = 0n;
  let nans = 0n;
  let lower: unknown = null;
  let upper: unknown = null;
  const isFloat = isFloatingBound(type);
  const spatial = bounds ? geospatialType(type) : undefined;
  const geometry =
    spatial && (spatial.type === 'GEOGRAPHY'
      ? new GeospatialMetrics(true, spatial.algorithm)
      : new GeospatialMetrics(false));
  const measureValues = type !== 'variant' && (bounds || isFloat);
  const retain = (value: unknown) =>
    value instanceof Uint8Array ? Uint8Array.from(value) : value;
  return {
    add(raw: unknown): void {
      if (raw == null) {
        nulls++;
      } else if (geometry) {
        geometry.add(binary(raw));
      } else if (measureValues) {
        const value = primitiveValue(type, raw);
        if (Number.isNaN(value)) {
          nans++;
          return;
        }
        if (!bounds) {
          return;
        }
        const newLower =
          lower === null || compareValues(type, value, lower) < 0;
        const newUpper =
          upper === null || compareValues(type, value, upper) > 0;
        if (newLower || newUpper) {
          const retained = retain(value);
          if (newLower) {
            lower = retained;
          }
          if (newUpper) {
            upper = retained;
          }
        }
      }
    },
    merge(metrics: ColumnMetrics): boolean {
      if (spatial) {
        return false;
      }
      nulls += metrics.nulls;
      nans += metrics.nans;
      if (bounds && metrics.lower !== null) {
        const value = decodeSingleValue(type, metrics.lower);
        if (lower === null || compareValues(type, value, lower) < 0) {
          lower = retain(value);
        }
      }
      if (bounds && metrics.upper !== null) {
        const value = decodeSingleValue(type, metrics.upper);
        if (upper === null || compareValues(type, value, upper) > 0) {
          upper = retain(value);
        }
      }
      return true;
    },
    finish(): ColumnMetrics {
      const box = geometry && geometry.box();
      return {
        nulls,
        nans,
        lower: (() => {
          if (box) {
            return encodeGeospatialBound(
              box.xmin,
              box.ymin,
              box.zmin,
              box.mmin,
            );
          }
          if (lower === null) {
            return null;
          }
          return encodeSingleValue(type, lower);
        })(),
        upper: (() => {
          if (box) {
            return encodeGeospatialBound(
              box.xmax,
              box.ymax,
              box.zmax,
              box.mmax,
            );
          }
          if (upper === null) {
            return null;
          }
          return encodeSingleValue(type, upper);
        })(),
      };
    },
  };
}

export function partitionSummary(
  type: Primitive,
  values: Iterable<unknown, unknown, unknown>,
): PartitionSummary {
  if (!hasBounds(type)) {
    return {
      containsNull: Array.from(values).some((item) => item == null),
      containsNaN: null,
      lowerBound: null,
      upperBound: null,
    };
  }
  const summary = valueSummary(type, true);
  for (const value of values) {
    summary.add(value);
  }
  const bound = summary.finish();
  return {
    containsNull: bound.nulls !== 0n,
    containsNaN: isFloatingBound(type) ? bound.nans !== 0n : null,
    lowerBound: bound.lower,
    upperBound: bound.upper,
  };
}

export function manifestPartitionSummaries(
  version: FormatVersion,
  types: ReadonlyMap<string, Primitive>,
  files: readonly { partition: Partition }[],
): PartitionSummary[] | null {
  const summaries: PartitionSummary[] = [];
  for (const [name, type] of types) {
    const summary = partitionSummary(
      type, files.map(({ partition }) => partition[name]),
    );
    if (version <= 3 && type === 'uuid' &&
      ambiguousUuidBounds(summary.lowerBound, summary.upperBound)) {
      // With a summary present, Java treats absent bounds as all null.
      return null;
    }
    summaries.push(summary);
  }
  return summaries.length ? summaries : null;
}

export function derivedValueSummary(type: Primitive): ColumnSummary {
  if (type === 'variant') {
    return variantBoundsSummary((valueType, bytes, upper) =>
      truncateBound(valueType, bytes, defaultMetrics, upper),
    );
  }
  const summary = valueSummary(
    type,
    hasBounds(type) || geospatialType(type) !== undefined,
  );
  return {
    add: summary.add,
    finish() {
      const result = summary.finish();
      return {
        ...result,
        lower: truncateBound(type, result.lower, defaultMetrics, false),
        upper: truncateBound(type, result.upper, defaultMetrics, true),
      };
    },
  };
}
