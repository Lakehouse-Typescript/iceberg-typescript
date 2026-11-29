import { IcebergError } from '../../../errors.js';
import type { ParquetReadProjection } from '../../../io/read-projection.js';
import type { RowBatch } from '../../../rows/batches.js';
import {
  readAheadBufferBudget, readAheadDemand,
} from '../../../io/read-ahead-budget.js';
import type { ParquetRowGroup } from '../layout.js';
import {
  ParquetReadAheadCapacityError, parquetGroupRetention,
} from './group-retention.js';
import type { ParquetGroupRetention } from './group-retention.js';

export type GroupBatches = Iterable<RowBatch, unknown, unknown>;
type ScheduledGroup =
  | { batches: GroupBatches; release: (() => void) | undefined }
  | { deferred: true }
  | { error: unknown };

export interface IndexedParquetBatch {
  start: number;
  end: number;
  batch: RowBatch;
}

export function* indexedBatches(
  batches: readonly IndexedParquetBatch[],
  length: number,
  onSkip: (rows: bigint) => void,
): Iterable<RowBatch, void, unknown> {
  let next = 0;
  for (const { start, end, batch } of batches) {
    if (start > next) {
      onSkip(BigInt(start - next));
    }
    yield batch;
    next = end;
  }
  if (next < length) {
    onSkip(BigInt(length - next));
  }
}

// Advance the row position when the skipped group is consumed.
export function skippedGroup(
  length: number,
  position: { onSkip(rows: bigint): void },
): Iterable<RowBatch, void, unknown> {
  return {
    [Symbol.iterator]() {
      position.onSkip(BigInt(length));
      return [][Symbol.iterator]();
    },
  };
}

export function matchingParquetRows(length: number): RowBatch {
  return {
    matchingRowCount: length,
    *[Symbol.iterator](): Generator<never, void, unknown> {},
  };
}

export async function* streamParquetGroups(
  groups: readonly ParquetRowGroup[],
  concurrency: number,
  readGroup: (
    group: ParquetRowGroup, retention?: ParquetGroupRetention,
  ) => Promise<GroupBatches>,
  projection: ParquetReadProjection,
): AsyncGenerator<RowBatch, void, unknown> {
  const budget = projection[readAheadBufferBudget];
  const demand = projection[readAheadDemand];
  const deferredGroups = new Set<number>();
  let activeGroup = 0;
  async function schedule(group: ParquetRowGroup): Promise<ScheduledGroup> {
    const speculative = () =>
      group.index !== activeGroup || demand?.needed === false;
    const retention = budget && speculative()
      ? parquetGroupRetention(budget, speculative) : undefined;
    try {
      return {
        batches: await readGroup(group, retention),
        release: retention?.release,
      };
    } catch (error) {
      retention?.release();
      if (error instanceof ParquetReadAheadCapacityError) {
        deferredGroups.add(group.index);
        return { deferred: true };
      }
      return { error };
    }
  }
  const pending = new Map<number, ReturnType<typeof schedule>>();
  let nextGroup = 0;
  try {
    for (const group of groups) {
      const { index } = group;
      activeGroup = index;
      while (pending.size < concurrency) {
        const next = groups[nextGroup];
        if (!next || (next.index !== activeGroup && deferredGroups.size)) {
          break;
        }
        nextGroup++;
        pending.set(next.index, schedule(next));
      }
      const read = pending.get(index);
      if (!read) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing scheduled Parquet row group ${index}`,
        );
      }
      const result = await read;
      if ('error' in result) {
        throw result.error;
      }
      const deferred = 'deferred' in result;
      if (deferred) {
        await demand?.wait();
        deferredGroups.delete(index);
      }
      const batches = deferred ? await readGroup(group) : result.batches;
      // Physical row positions advance only when the consumer reaches a group's
      // batches.
      for (const batch of batches) {
        yield batch;
      }
      if ('release' in result) {
        result.release?.();
      }
      pending.delete(index);
    }
  } finally {
    if (pending.size) {
      projection.cancelParquetReads?.();
      for (const result of await Promise.all(pending.values())) {
        if ('release' in result) {
          result.release?.();
        }
      }
    }
  }
}
