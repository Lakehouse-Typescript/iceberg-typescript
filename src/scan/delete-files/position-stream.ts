import { requiredValue } from '../../required-value.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { ExcludedRows } from '../../rows/batches.js';
import { IcebergError } from '../../errors.js';
import { countRemainingRows, positionDeleteMask } from './masks.js';
import type { PositionDeletes } from './masks.js';
import type { readPositionDeleteBatches } from './positions.js';

type Batches = ReturnType<typeof readPositionDeleteBatches>;

export class PositionDeleteStream {
  private entries: NonNullable<
    Awaited<ReturnType<Batches['next']>>['value']
  > | undefined;
  private pending: bigint | undefined;
  private previous = -1n;
  private ended = false;

  constructor(
    private readonly batches: Batches,
    private readonly storedPath: string,
    private readonly deletePath: string,
  ) {}

  async through(
    end: bigint,
    visit: (position: bigint) => void,
  ): Promise<bigint | undefined> {
    if (this.pending !== undefined && this.pending >= end) {
      return this.pending;
    }
    if (this.pending !== undefined) {
      visit(this.pending);
      this.pending = undefined;
    }
    while (!this.ended) {
      if (!this.entries) {
        const batch = await this.batches.next();
        if (batch.done) {
          this.ended = true;
          break;
        }
        this.entries = batch.value;
      }
      for (
        let entry = this.entries.next();
        !entry.done;
        entry = this.entries.next()
      ) {
        const [path, position] = entry.value;
        if (path !== this.storedPath) {
          continue;
        }
        if (position < this.previous) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Position deletes are out of order in ${this.deletePath}`,
          );
        }
        this.previous = position;
        if (position >= end) {
          this.pending = position;
          return position;
        }
        visit(position);
      }
      this.entries = undefined;
    }
  }

  close(): ReturnType<Batches['return']> {
    this.entries?.return(undefined);
    this.entries = undefined;
    return this.batches.return(undefined);
  }
}

export async function closePositionDeleteStreams(
  streams: readonly PositionDeleteStream[],
): Promise<void> {
  await Promise.allSettled(streams.map((stream) => stream.close()));
}

export async function streamedDeleteMask(
  streams: readonly PositionDeleteStream[],
  start: bigint,
  rows: number,
): Promise<ExcludedRows | undefined> {
  if (rows === 0) {
    return;
  }
  let mask: Uint8Array | undefined;
  let count = 0;
  const end = start + BigInt(rows);
  const mark = (position: bigint) => {
    if (position >= start) {
      mask ??= new Uint8Array(rows);
      const offset = Number(position - start);
      if (!mask[offset]) {
        mask[offset] = 1;
        count++;
      }
    }
  };
  for (const stream of streams) {
    await stream.through(end, mark);
  }
  return mask && { mask, count };
}

function overlappingPositions(
  streamed: Uint8Array,
  indexed: Uint8Array | undefined,
): number {
  if (!indexed) {
    return 0;
  }
  let count = 0;
  for (let i = 0; i < streamed.length; i++) {
    count += requiredValue(
      streamed[i],
      "overlappingPositions streamed element",
    ) & requiredValue(
      indexed[i],
      "overlappingPositions indexed element",
    );
  }
  return count;
}

export async function countWithPositionDeleteStreams(
  file: ContentFileDescriptor,
  indexed: readonly PositionDeletes[],
  streams: readonly PositionDeleteStream[],
): Promise<bigint> {
  const blockSize = 8192n;
  const indexedMask = indexed.length ? positionDeleteMask(indexed) : undefined;
  let remaining = countRemainingRows(file, indexed);
  try {
    let end = 0n;
    for (;;) {
      let start = file.recordCount;
      for (const stream of streams) {
        const position = await stream.through(end, () => {});
        if (position !== undefined && position < start) {
          start = position;
        }
      }
      if (start === file.recordCount) {
        return remaining;
      }
      end = start + blockSize;
      if (end > file.recordCount) {
        end = file.recordCount;
      }
      const rows = Number(end - start);
      const streamed = await streamedDeleteMask(streams, start, rows);
      if (streamed) {
        const indexedRows = indexedMask?.(start, rows);
        const overlap = overlappingPositions(streamed.mask, indexedRows?.mask);
        remaining -= BigInt(streamed.count - overlap);
      }
    }
  } finally {
    await closePositionDeleteStreams(streams);
  }
}
