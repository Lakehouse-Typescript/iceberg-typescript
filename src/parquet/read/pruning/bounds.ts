import type { SchemaTree } from '../../types.js';
import { readParquetBound } from '../../layout.js';
import { parquetPrimitiveReader } from '../values/index.js';
import type { PredicateMetrics } from '../../../predicate/index.js';
import { compareValues, encodeSingleValue }
  from '../../../metrics/bounds-values.js';
import type {
  PrunablePrimitive,
  MissingParquetColumn,
} from './types.js';

function parquetStatistic(
  node: SchemaTree,
  type: PrunablePrimitive,
  bytes: Uint8Array,
): unknown {
  const raw = readParquetBound(node.element, bytes);
  return raw === undefined || Number.isNaN(raw)
    ? undefined
    : parquetPrimitiveReader(node.element, type)(raw);
}

export function addMissingParquetMetrics(
  metrics: PredicateMetrics,
  columns: readonly MissingParquetColumn[],
): void {
  const rows = metrics.recordCount;
  for (const { id, isNull, isNaN, nullableParent, bound } of columns) {
    (metrics.valueCounts ??= new Map()).set(id, rows);
    if (isNull || !nullableParent) {
      (metrics.nullCounts ??= new Map()).set(id, isNull ? rows : 0n);
    }
    if (!isNaN || !nullableParent) {
      (metrics.nanCounts ??= new Map()).set(id, isNaN ? rows : 0n);
    }
    if (bound !== undefined) {
      (metrics.lowerBounds ??= new Map()).set(id, bound);
      (metrics.upperBounds ??= new Map()).set(id, bound);
    }
  }
}

export function orderedPrimitive(node: Pick<SchemaTree, 'element'>): boolean {
  const logical = node.element.logical_type;
  // Half-float bounds require decoding before comparison.
  return (
    logical?.type !== 'FLOAT16' &&
    !(logical?.type === 'INTEGER' && !logical.isSigned) &&
    !node.element.converted_type?.startsWith('UINT_')
  );
}

export function parquetBounds(
  node: SchemaTree,
  type: PrunablePrimitive,
  min: Uint8Array | undefined,
  max: Uint8Array | undefined,
): readonly [Uint8Array | undefined, Uint8Array | undefined] | undefined {
  const floating =
    node.element.type === 'FLOAT' || node.element.type === 'DOUBLE';
  let lower =
    min instanceof Uint8Array ? parquetStatistic(node, type, min) : undefined;
  let upper =
    max instanceof Uint8Array ? parquetStatistic(node, type, max) : undefined;
  if (floating && lower === 0) {
    lower = -0;
  }
  if (floating && upper === 0) {
    upper = 0;
  }
  if (
    lower !== undefined &&
    upper !== undefined &&
    compareValues(type, lower, upper) > 0
  ) {
    return;
  }
  return [
    lower === undefined ? undefined : encodeSingleValue(type, lower),
    upper === undefined ? undefined : encodeSingleValue(type, upper),
  ];
}
