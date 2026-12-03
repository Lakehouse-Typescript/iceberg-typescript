import { requiredValue } from '../../required-value.js';
import type { DeletionVector } from '../../deletes/deletion-vector.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import { IcebergError } from '../../errors.js';
import type { ExcludedRows } from '../../rows/batches.js';
import { lowerBound } from '../../values/binary-search.js';
import { markDeletionVectorRows } from '../../deletes/vector-mask.js';

export type PositionDeletes = Set<bigint> | DeletionVector;
export const verifiedPositionCounts = new WeakMap<
  Set<bigint>,
  { records: bigint; remaining: bigint } | null
>();

export function countRemainingRows(
  file: ContentFileDescriptor,
  deletes: readonly PositionDeletes[],
): bigint {
  if (file.recordCount < 0n) {
    throw new IcebergError('CORRUPT_DATA', `Invalid row count in ${file.path}`);
  }
  const single = deletes.length === 1 ? deletes[0] : undefined;
  const positions = single instanceof Set ? single : undefined;
  const saved = positions && verifiedPositionCounts.get(positions);
  if (saved?.records === file.recordCount) {
    return saved.remaining;
  }
  if (single && !(single instanceof Set)) {
    const outside = single.positions(file.recordCount)[Symbol.iterator]();
    if (outside.next().done) {
      return file.recordCount - single.cardinality;
    }
  }
  let count = file.recordCount;
  const seen = deletes.length > 1 ? new Set<bigint>() : undefined;
  for (const source of deletes) {
    for (const position of source instanceof Set
      ? source
      : source.positions(0n, file.recordCount)) {
      if (position >= file.recordCount || seen?.has(position)) {
        continue;
      }
      seen?.add(position);
      count--;
    }
  }
  if (positions && saved !== undefined) {
    verifiedPositionCounts.set(positions, {
      records: file.recordCount,
      remaining: count,
    });
  }
  return count;
}

function orderedDeletePositions(
  positions: Set<bigint>,
): Iterable<bigint, undefined, unknown> {
  let last = -1n;
  for (const position of positions) {
    if (position < last) {
      return [...positions].sort((a, b) => {
        if (a < b) {
          return -1;
        }
        if (a > b) {
          return 1;
        }
        return 0;
      });
    }
    last = position;
  }
  return positions;
}

// Loaded position delete sets are immutable after collection.
const numericPositionDeletes = new WeakMap<Set<bigint>, Uint32Array | null>();

function numericDeletePositions(source: Set<bigint>): Uint32Array | undefined {
  if (source.size > 65_536) {
    return;
  }
  const known = numericPositionDeletes.get(source);
  if (known !== undefined) {
    return known ?? undefined;
  }
  const values = new Uint32Array(source.size);
  let index = 0;
  let previous = -1;
  let sorted = true;
  for (const position of source) {
    if (position < 0n || position > 0xffffffffn) {
      numericPositionDeletes.set(source, null);
      return;
    }
    const value = Number(position);
    values[index++] = value;
    sorted &&= value >= previous;
    previous = value;
  }
  if (!sorted) {
    values.sort();
  }
  numericPositionDeletes.set(source, values);
  return values;
}

type PositionCursor =
  | { numeric: Uint32Array }
  | { vector: DeletionVector }
  | { indexed: BigInt64Array }
  | {
      iterator: Iterator<bigint, undefined, unknown>;
      next: IteratorResult<bigint, undefined>;
    };

const positionMasks = new WeakMap<
  PositionDeletes,
  Map<number, ExcludedRows | null>
>();
const positionMaskRows = 8192;

function excludePositionRows(
  cursor: Exclude<PositionCursor, { vector: DeletionVector }>,
  start: bigint,
  end: bigint,
  exclude: (offset: number) => void,
): void {
  if ('numeric' in cursor) {
    const positions = cursor.numeric;
    const from = Number(start);
    const to = Number(end);
    const first = lowerBound(
      positions.length,
      (index) => requiredValue(
        positions[index],
        "excludePositionRows positions position",
      ) - from,
    );
    for (let index = first; ; index++) {
      const position = positions[index];
      if (position === undefined || position >= to) {
        break;
      }
      exclude(position - from);
    }
    return;
  }
  if ('indexed' in cursor) {
    const positions = cursor.indexed;
    const first = lowerBound(positions.length, (index) => {
      const position = positions[index];
      if (position === undefined) {
        throw new IcebergError(
          'INVALID_METADATA',
          'Invalid position delete index',
        );
      }
      return position < start ? -1 : 0;
    });
    for (let index = first; ; index++) {
      const position = positions[index];
      if (position === undefined || position >= end) {
        break;
      }
      exclude(Number(position - start));
    }
    return;
  }
  while (!cursor.next.done && cursor.next.value < end) {
    if (cursor.next.value >= start) {
      exclude(Number(cursor.next.value - start));
    }
    cursor.next = cursor.iterator.next();
  }
}

export function positionDeleteMask(
  deletes: readonly PositionDeletes[],
  splitIndexes?: Map<Set<bigint>, BigInt64Array | null>,
) {
  const cursors = deletes.map((source): PositionCursor => {
    if (!(source instanceof Set)) {
      return { vector: source };
    }
    const numeric = numericDeletePositions(source);
    if (numeric) {
      return { numeric };
    }
    if (splitIndexes) {
      const cached = splitIndexes.get(source);
      splitIndexes.delete(source);
      const indexed =
        cached === null
          ? BigInt64Array.from(orderedDeletePositions(source))
          : cached;
      if (splitIndexes.size === 8) {
        const oldest = splitIndexes.keys().next();
        splitIndexes.delete(requiredValue(
          oldest.value,
          "positionDeleteMask oldest.value value",
        ));
      }
      splitIndexes.set(source, indexed ?? null);
      if (indexed) {
        return { indexed };
      }
    }
    const iterator = orderedDeletePositions(source)[Symbol.iterator]();
    return { iterator, next: iterator.next() };
  });
  const single = deletes.length === 1 && deletes[0];
  const reusable =
    single &&
    (single instanceof Set
      ? single.size >= 256 && 'numeric' in requiredValue(
        cursors[0],
        "positionDeleteMask cursors element",
      )
      : single.cardinality >= 256n)
      ? single
      : undefined;
  const existing = reusable && positionMasks.get(reusable);
  const remembered: Map<number, ExcludedRows | null> | undefined = reusable
    ? (existing ?? new Map())
    : undefined;
  if (reusable && remembered && !existing) {
    positionMasks.set(reusable, remembered);
  }

  return (start: bigint, rows: number): ExcludedRows | undefined => {
    const key =
      remembered &&
      rows <= positionMaskRows &&
      start >= 0n &&
      start <= 0xffffffffn
        ? Number(start) * (positionMaskRows + 1) + rows
        : undefined;
    if (key !== undefined) {
      const cached = remembered?.get(key);
      if (cached !== undefined) {
        return cached ?? undefined;
      }
    }
    const end = start + BigInt(rows);
    let mask: Uint8Array | undefined;
    let count = 0;
    const exclude = (offset: number): void => {
      mask ??= new Uint8Array(rows);
      if (!mask[offset]) {
        mask[offset] = 1;
        count++;
      }
    };
    for (const cursor of cursors) {
      if ('vector' in cursor) {
        mask ??= new Uint8Array(rows);
        const marked = markDeletionVectorRows(cursor.vector, start, mask);
        if (marked !== undefined) {
          count += marked;
          continue;
        }
        for (const position of cursor.vector.positions(start, end)) {
          exclude(Number(position - start));
        }
        continue;
      }
      excludePositionRows(cursor, start, end, exclude);
    }
    const result = mask && count ? { mask, count } : undefined;
    if (key !== undefined && remembered) {
      if (remembered.size === 6) {
        const oldest = remembered.keys().next();
        remembered.delete(requiredValue(
          oldest.value,
          "positionDeleteMask oldest.value value",
        ));
      }
      remembered.set(key, result ?? null);
    }
    return result;
  };
}
