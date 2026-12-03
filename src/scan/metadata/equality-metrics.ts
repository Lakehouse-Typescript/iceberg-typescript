import type { ContentFileDescriptor, EqualityDeleteFile }
  from '../../manifests/index.js';
import type { Primitive, Schema } from '../../metadata/index.js';
import { compareValues, decodeMetricBounds, hasBounds }
  from '../../metrics/bounds-values.js';

interface KeyRange {
  nulls: bigint;
  allNull: boolean;
  lower: ReturnType<typeof decodeMetricBounds>[0];
  upper: ReturnType<typeof decodeMetricBounds>[1];
}

/**
 * Rules out equality deletes when any key column has no value in common with
 * the data file.
 */
export class EqualityDeleteMetrics {
  private readonly types = new Map<number, Primitive>();
  private readonly ranges = new WeakMap<
    ContentFileDescriptor,
    Map<number, KeyRange | undefined>
  >();

  constructor(schema: Schema, changedTypes: ReadonlySet<number>) {
    for (const { id, type } of schema.fields) {
      if (
        typeof type === 'string' &&
        type !== 'float' &&
        type !== 'double' &&
        hasBounds(type) &&
        !changedTypes.has(id)
      ) {
        this.types.set(id, type);
      }
    }
  }

  mightMatch(
    data: ContentFileDescriptor,
    deletion: EqualityDeleteFile,
  ): boolean {
    for (const id of deletion.equalityIds) {
      const type = this.types.get(id);
      if (!type) {
        continue;
      }
      const deleted = this.range(deletion, id, type);
      if (!deleted) {
        continue;
      }
      const stored = this.range(data, id, type);
      if (!stored || (stored.nulls > 0n && deleted.nulls > 0n)) {
        continue;
      }
      if (stored.allNull || deleted.allNull) {
        return false;
      }
      if (
        stored.lower !== undefined &&
        deleted.upper !== undefined &&
        compareValues(type, stored.lower, deleted.upper) > 0
      ) {
        return false;
      }
      if (
        stored.upper !== undefined &&
        deleted.lower !== undefined &&
        compareValues(type, stored.upper, deleted.lower) < 0
      ) {
        return false;
      }
    }
    return true;
  }

  private range(
    file: ContentFileDescriptor,
    id: number,
    type: Primitive,
  ): KeyRange | undefined {
    let ranges = this.ranges.get(file);
    if (!ranges) {
      ranges = new Map();
      this.ranges.set(file, ranges);
    }
    if (!ranges.has(id)) {
      ranges.set(id, readKeyRange(file, id, type));
    }
    return ranges.get(id);
  }
}

function readKeyRange(
  file: ContentFileDescriptor,
  id: number,
  type: Primitive,
): KeyRange | undefined {
  if (file.tightStats === false) {
    return;
  }
  const { recordCount } = file;
  const nulls = file.nullCounts?.get(id);
  // Missing columns may use a schema default. Only compare files that measured
  // every row.
  if (
    recordCount <= 0n ||
    file.valueCounts?.get(id) !== recordCount ||
    nulls === undefined ||
    nulls < 0n ||
    nulls > recordCount
  ) {
    return;
  }
  const allNull = nulls === recordCount;
  const lowerBytes = file.lowerBounds?.get(id);
  const upperBytes = file.upperBounds?.get(id);
  try {
    const [lower, upper] = decodeMetricBounds(type, lowerBytes, upperBytes);
    if (
      lower !== undefined &&
      upper !== undefined &&
      compareValues(type, lower, upper) > 0
    ) {
      return;
    }
    return { nulls, allNull, lower, upper };
  } catch {
    return undefined;
  }
}
