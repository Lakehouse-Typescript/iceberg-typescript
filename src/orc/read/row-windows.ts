import type { OrcStripePruning } from './statistics.js';
import { encryptedStripeRanges } from './encryption.js';
import type {
  OrcStripeColumns,
  OrcStream,
  OrcRowWindow,
  OrcStreamSeek,
} from './row-groups.js';
import { planOrcRowWindows } from './row-groups.js';
import { decodeStream } from './stripe-streams.js';
import type { OrcTail, OrcLayout, StripeInfo } from './file-tail.js';

export function statisticRanges(
  tail: OrcTail,
  layout: OrcLayout,
  pruning: OrcStripePruning | undefined,
) {
  if (
    pruning?.usesEncryptedStatistics &&
    tail.encryption &&
    layout.metadataOffset > layout.stripesEnd
  ) {
    try {
      return encryptedStripeRanges(
        tail.encryption,
        layout.stripesEnd,
        layout.metadataOffset,
      );
    } catch {
      // The data streams use independent metadata.
    }
  }
}

export function* rowWindows(
  tail: OrcTail,
  stripe: StripeInfo,
  columns: OrcStripeColumns,
  needed: ReadonlyMap<number, boolean>,
  pruning: OrcStripePruning | undefined,
): Generator<OrcStream, OrcRowWindow[] | undefined, Buffer | undefined> {
  if (!pruning) {
    return;
  }
  const windows = planOrcRowWindows(
    pruning,
    stripe.count,
    tail.rowIndexStride,
    columns,
    tail.types,
    needed,
    tail,
  );
  let plan = windows.next();
  while (!plan.done) {
    const stream = plan.value;
    const bytes = yield stream;
    let index: Buffer | undefined;
    try {
      if (bytes) {
        index = decodeStream(tail, columns, bytes, stream.column, stream.kind);
      }
    } catch {
      // The stripe can still be read when an optional index is unavailable.
    }
    plan = windows.next(index);
  }
  return plan.value;
}

export function* windowPositions(
  windows: readonly OrcRowWindow[],
  count: number,
  onSkip: (count: bigint) => void,
): Iterable<OrcRowWindow, void, unknown> {
  let position = 0;
  for (const window of windows) {
    if (window.start > position) {
      onSkip(BigInt(window.start - position));
    }
    yield window;
    position = window.end;
  }
  if (position < count) {
    onSkip(BigInt(count - position));
  }
}

export function windowStreams(
  streams: readonly OrcStream[],
  needed: ReadonlyMap<number, boolean>,
  seek: ReadonlyMap<number, OrcStreamSeek>,
): OrcStream[] {
  return streams.flatMap((stream) => {
    if (!stream.length || !needed.has(stream.column)) {
      return [];
    }
    const position = seek.get(stream.key);
    return position
      ? [
          {
            ...stream,
            offset: stream.offset + position.offset,
            length: position.length,
          },
        ]
      : [stream];
  });
}
