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
  maxUpper: NonNullable<KeyRange['upper']>;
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
        intervals.push({ entry, lower: range.lower, maxUpper: range.upper });
      }
    }

    sortIntervals(intervals, type);
    const at = (index: number) =>
      requiredValue(intervals[index], 'Delete interval');
    return (data, sequenceCandidates) => {
      const range = this.range(data, id, type);
      if (!range || range.lower === undefined || range.upper === undefined) {
        return;
      }
      const { lower, upper } = range;
      const start = lowerBound(intervals.length, (index) =>
        compareValues(type, at(index).maxUpper, lower),
      );
      const end = lowerBound(intervals.length, (index) =>
        compareValues(type, at(index).lower, upper) <= 0 ? -1 : 0,
      );
      // Avoid copying and reordering broad matches.
      if (end - start + other.length >= sequenceCandidates / reductionFactor) {
        return;
      }
      const matches = other.slice();
      for (let i = start; i < end; i++) {
        matches.push(at(i).entry);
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

function sortIntervals(intervals: DeleteInterval[], type: Primitive): void {
  intervals.sort((a, b) => compareValues(type, a.lower, b.lower));
  // A previous interval may extend past many shorter ones. Prefix maxima
  // let us binary search both ends without skipping those earlier deletes.
  let previous: DeleteInterval | undefined;
  for (const current of intervals) {
    if (previous &&
        compareValues(type, previous.maxUpper, current.maxUpper) > 0) {
      current.maxUpper = previous.maxUpper;
    }
    previous = current;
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
