import type { ContentFileDescriptor, EqualityDeleteFile }
  from '../../manifests/index.js';
import { FileContent } from '../../manifests/wire.js';
import type { Primitive, Schema } from '../../metadata/index.js';
import { compareValues, decodeMetricBounds, hasBounds }
  from '../../metrics/bounds-values.js';
import { requiredValue } from '../../required-value.js';
import { lowerBound } from '../../values/binary-search.js';
import type { IndexedDelete } from '../planning/delete-index.js';

interface KeyRange {
  nulls: bigint;
  allNull: boolean;
  lower: ReturnType<typeof decodeMetricBounds>[0];
  upper: ReturnType<typeof decodeMetricBounds>[1];
}

interface DeleteInterval {
  entry: IndexedDelete;
  lower: NonNullable<KeyRange['lower']>;
  upper: NonNullable<KeyRange['upper']>;
}

export type EqualityRangeLookup = (
  data: ContentFileDescriptor,
  sequenceCandidates: number,
) => IndexedDelete[] | undefined;

// Copy and restore manifest order only if the index removes at least 75%.
const reductionFactor = 4;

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

  /** Narrow a group by one equality field. The usual checks still apply. */
  indexRanges(entries: readonly IndexedDelete[]): EqualityRangeLookup | null {
    const first = entries.find(({ deletion }) =>
      deletion.file.content === FileContent.EqualityDeletes
    );
    const id = first?.deletion.file.equalityIds?.find((key) =>
      this.types.has(key)
    );
    if (id === undefined) {
      return null;
    }
    const type = requiredValue(this.types.get(id), 'Equality key type');
    const intervals: DeleteInterval[] = [];
    const other: IndexedDelete[] = [];
    for (const entry of entries) {
      const { file } = entry.deletion;
      const range = file.content === FileContent.EqualityDeletes &&
        file.equalityIds.includes(id) && this.range(file, id, type);
      // Nulls can match even when the non-null ranges are disjoint.
      if (!range || range.nulls > 0n ||
          range.lower === undefined || range.upper === undefined) {
        other.push(entry);
        if (other.length >= entries.length / reductionFactor) {
          return null;
        }
      } else {
        intervals.push({ entry, lower: range.lower, upper: range.upper });
      }
    }

    intervals.sort((a, b) => compareValues(type, a.lower, b.lower));
    const at = (index: number) =>
      requiredValue(intervals[index], 'Delete interval');
    const nested = intervals.some(({ upper }, i) =>
      i > 0 && compareValues(type, at(i - 1).upper, upper) > 0
    );
    const collectEarlier =
      nested ? indexEarlierIntervals(intervals, type) : undefined;
    return (data, sequenceCandidates) => {
      const range = this.range(data, id, type);
      if (!range || range.lower === undefined || range.upper === undefined) {
        return;
      }
      const { lower, upper } = range;
      const end = lowerBound(intervals.length, (index) =>
        compareValues(type, at(index).lower, upper) <= 0 ? -1 : 0,
      );
      // Ordered ends allow two binary searches. For nested intervals, first
      // take all deletes starting inside the data range, then check earlier
      // starts whose upper bound still reaches it.
      const start = lowerBound(end, (index) =>
        compareValues(type, nested ? at(index).lower : at(index).upper, lower),
      );
      // Avoid copying and reordering broad matches.
      const limit = sequenceCandidates / reductionFactor;
      if (end - start + other.length >= limit) {
        return;
      }
      const matches = other.slice();
      for (let i = start; i < end; i++) {
        matches.push(at(i).entry);
      }
      if (collectEarlier && !collectEarlier(start, lower, matches, limit)) {
        return;
      }
      return matches.sort((a, b) => a.order - b.order);
    };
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

// A Fenwick tree stores the maximum upper bound in each block ending at i
// (one-based). A wide delete only affects blocks that actually contain it.
function indexEarlierIntervals(intervals: DeleteInterval[], type: Primitive) {
  // The lowest set bit gives the number of intervals in the block.
  const blockSize = (i: number) => (i & -i) >>> 0;
  const maxima = intervals.map(({ upper }) => upper);
  const maximum = (i: number) =>
    requiredValue(maxima[i - 1], 'Delete block maximum');
  for (let i = 1; i <= maxima.length; i++) {
    const parent = i + blockSize(i);
    if (parent <= maxima.length &&
        compareValues(type, maximum(i), maximum(parent)) > 0) {
      maxima[parent - 1] = maximum(i);
    }
  }
  return (
    end: number, lower: DeleteInterval['lower'],
    matches: IndexedDelete[], limit: number,
  ): boolean => {
    while (end > 0) {
      if (compareValues(type, maximum(end), lower) < 0) {
        end -= blockSize(end);
        continue;
      }
      // Check the last interval, exposing smaller blocks for the next step.
      const interval = requiredValue(intervals[--end], 'Delete interval');
      if (compareValues(type, interval.upper, lower) >= 0) {
        matches.push(interval.entry);
        if (matches.length >= limit) {
          return false;
        }
      }
    }
    return true;
  };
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
