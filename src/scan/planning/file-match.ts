import type { Row } from '../../rows/index.js';
/**
 * Decides from identity partition values and manifest metrics whether every row
 * in a data file matches
 * a predicate. Scans use this to skip row filtering, and counts use it to skip
 * reading data.
 *
 * A check returns true only when the answer is certain. Otherwise the caller
 * reads and filters rows.
 */
import { fieldPath } from '../../metadata/schema/fields.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import { isRecord, singleTransformSource } from '../../metadata/index.js';
import type { Field, PartitionSpec, Primitive, Schema }
  from '../../metadata/index.js';
import {
  compareValues,
  decodeSingleValue,
  encodeSingleValue,
  hasBounds,
} from '../../metrics/bounds-values.js';
import { partitionSourceBounds } from '../../metrics/partition-bounds.js';
import type {
  BoundPredicate,
  Predicate,
  PredicateMetrics,
} from '../../predicate/index.js';
import { partitionParameter, primitiveValue } from '../../values/index.js';

export function identityPartitionValues(
  spec: PartitionSpec,
  partition: ContentFileDescriptor['partition'],
): Map<number, unknown> {
  const identity = new Map<number, unknown>();
  for (const field of spec.fields) {
    const source = field['source-id'];
    if (
      source !== undefined &&
      field.transform === 'identity' &&
      Object.hasOwn(partition, field.name)
    ) {
      identity.set(source, partition[field.name]);
    }
  }
  return identity;
}

export function matchesIdentityPartition(
  predicate: BoundPredicate | undefined,
  schema: Schema,
  identity: ReadonlyMap<number, unknown>,
  changedTypes: ReadonlySet<number>,
): boolean | undefined {
  if (!predicate) {
    return true;
  }
  const row: Row = { __proto__: null };
  try {
    for (const id of predicate.fieldIds) {
      const value = identity.get(id);
      if (value === undefined || changedTypes.has(id)) {
        return;
      }
      const path = fieldPath(schema.fields, id);
      const field = path?.at(-1);
      if (!path || !field || typeof field.type !== 'string') {
        return;
      }
      let parent = row;
      for (const ancestor of path.slice(0, -1)) {
        const child: unknown = (parent[ancestor.name] ??= { __proto__: null });
        if (!isRecord(child)) {
          return;
        }
        parent = child;
      }
      parent[field.name] =
        value === null ? null : primitiveValue(field.type, value);
    }
    return predicate.evaluate(row) === true;
  } catch {
    // The reader can evaluate rows when partition values cannot be interpreted
    // here.
    return undefined;
  }
}

export function partitionPredicatesMatch(
  predicate: BoundPredicate,
  spec: PartitionSpec,
  partition: ContentFileDescriptor['partition'],
  fields: ReadonlyMap<number, Field>,
  changedTypes: ReadonlySet<number>,
): boolean {
  if (!predicate.allMatch || !spec.fields.length) {
    return false;
  }
  // Use one possible row to prove the predicate over every value a partition
  // can represent.
  const metrics = {
    recordCount: 1n,
    valueCounts: new Map<number, bigint>(),
    nullCounts: new Map<number, bigint>(),
    nanCounts: new Map<number, bigint>(),
    lowerBounds: new Map<number, Uint8Array>(),
    upperBounds: new Map<number, Uint8Array>(),
  };
  for (const field of spec.fields) {
    const transform = partitionParameter(field.transform);
    if (
      !transform ||
      transform.kind === 'void' ||
      !Object.hasOwn(partition, field.name)
    ) {
      continue;
    }
    const id = singleTransformSource(field);
    const type = fields.get(id)?.type;
    if (
      !predicate.fieldIds.has(id) ||
      changedTypes.has(id) ||
      typeof type !== 'string' ||
      !hasBounds(type)
    ) {
      continue;
    }
    const value = partition[field.name];
    metrics.valueCounts.set(id, 1n);
    metrics.nullCounts.set(id, value == null ? 1n : 0n);
    if (transform.kind === 'identity') {
      metrics.nanCounts.set(id, Number.isNaN(value) ? 1n : 0n);
    }
    if (metrics.lowerBounds.has(id) && transform.kind !== 'identity') {
      continue;
    }
    try {
      const bounds = partitionSourceBounds(type, transform, value);
      if (!bounds) {
        continue;
      }
      const lower = encodeSingleValue(type, bounds.lower);
      const upper =
        bounds.upper === undefined
          ? undefined
          : encodeSingleValue(type, bounds.upper);
      metrics.lowerBounds.set(id, lower);
      if (upper !== undefined) {
        metrics.upperBounds.set(id, upper);
      }
    } catch {
      // An unreadable bound leaves only null and NaN facts available for proof.
    }
  }
  return predicate.allMatch(metrics);
}

export function manifestPredicatesMatch(
  file: ContentFileDescriptor,
  user: BoundPredicate | undefined,
  residual: BoundPredicate | undefined,
  fields: ReadonlyMap<number, Field>,
): boolean {
  const counts = file.valueCounts;
  if (file.recordCount <= 0n || file.tightStats === false || !counts?.size) {
    return false;
  }
  const ids =
    user && residual
      ? new Set([...user.fieldIds, ...residual.fieldIds])
      : (user ?? residual)?.fieldIds;
  if (!ids?.size) {
    return false;
  }
  const metrics = checkedManifestMetrics(file, counts, ids, fields);
  return (
    metrics !== undefined &&
    (!user || user.allMatch?.(metrics) === true) &&
    (!residual || residual.allMatch?.(metrics) === true)
  );
}

function checkedManifestMetrics(
  file: ContentFileDescriptor,
  counts: Map<number, bigint>,
  ids: ReadonlySet<number>,
  fields: ReadonlyMap<number, Field>,
): PredicateMetrics | undefined {
  const {
    recordCount,
    nullCounts = null,
    nanCounts = null,
    lowerBounds = null,
    upperBounds = null,
  } = file;
  const metrics = {
    recordCount,
    valueCounts: counts,
    nullCounts,
    nanCounts,
    lowerBounds,
    upperBounds,
  };
  let valueCounts: Map<number, bigint> | undefined;
  for (const id of ids) {
    const type = fields.get(id)?.type;
    if (typeof type !== 'string' || !hasBounds(type)) {
      continue;
    }
    const valid = checkedFieldStats(metrics, id, type);
    if (valid === false) {
      return;
    }
    if (valid === true) {
      (valueCounts ??= new Map()).set(id, recordCount);
    }
  }
  if (valueCounts) {
    metrics.valueCounts = valueCounts;
    return metrics;
  }
}

// True means these complete stats can prove a match. Undefined leaves the
// field out of the proof, and false means the file needs row evaluation.
function checkedFieldStats(
  {
    recordCount,
    valueCounts,
    nullCounts,
    nanCounts,
    lowerBounds,
    upperBounds,
  }: PredicateMetrics,
  id: number,
  type: Primitive,
): boolean | undefined {
  const nulls = nullCounts?.get(id);
  const min = lowerBounds?.get(id);
  const max = upperBounds?.get(id);
  const complete = valueCounts?.get(id) === recordCount;
  // Data files can contain dates even after their original schema expires.
  const needsTimestampBounds =
    (type === 'timestamp' || type === 'timestamp_ns') &&
    (!complete || nulls !== recordCount);
  if (needsTimestampBounds && (!min || !max)) {
    return false;
  }
  if (!complete && !needsTimestampBounds) {
    return;
  }
  const nans =
    type === 'float' || type === 'double' ? nanCounts?.get(id) : undefined;
  if (
    (nulls ?? 0n) < 0n ||
    (nans ?? 0n) < 0n ||
    (nulls ?? 0n) + (nans ?? 0n) > recordCount
  ) {
    return false;
  }
  if (!validManifestBounds(type, min, max)) {
    return false;
  }
  if (complete) {
    return true;
  }
}

function validManifestBounds(
  type: Primitive,
  min: Uint8Array | undefined,
  max: Uint8Array | undefined,
): boolean {
  try {
    const lower = min === undefined ? undefined : decodeSingleValue(type, min);
    const upper = max === undefined ? undefined : decodeSingleValue(type, max);
    return !Number.isNaN(lower) && !Number.isNaN(upper) &&
      (lower === undefined || upper === undefined ||
        !(compareValues(type, lower, upper) > 0));
  } catch {
    return false;
  }
}

export function isDirectColumnPredicate(predicate: Predicate): boolean {
  if (predicate.op === 'and' || predicate.op === 'or') {
    return predicate.predicates.every(isDirectColumnPredicate);
  }
  if (predicate.op === 'not') {
    return isDirectColumnPredicate(predicate.predicate);
  }
  // Expressions and transforms can fail even when a sibling determines the
  // result.
  return 'column' in predicate && predicate.transform === undefined;
}
