import { captureReadLimits } from '../../io/read/limits.js';
import type { LocalReadIdentity } from '../../io/types.js';
import type { StripeKeys } from './encryption.js';
import { getIcebergErrorCode } from '../../errors.js';
import { orcReadLimits } from '../read-limits.js';
import type { OrcLayout, OrcTail } from './file-tail.js';
import {
  publicStripeStatistics, stripeDataStreams, stripeKeyRequests, stripeMatches,
  stripePruning, stripeRecordReader, stripeWindowBatch,
} from './stripe-read.js';
import type { OrcStripeRead, StripeStatisticsInput } from './stripe-read.js';
import type { Schema, SchemaInput } from '../../metadata/index.js';
import { cloneSchema } from '../../metadata/schema/schema.js';
import type { OrcReadProjection } from '../../io/read/projection.js';
import type { OrcReadLimitOptions } from '../../io/read/limits.js';
import type { RowBatch } from '../../rows/batches.js';
import type { Row } from '../../rows/index.js';
import {
  orcKeyCache,
  resolveOrcKeysSync,
  encryptedColumnSizes,
} from './encryption.js';
import type { OrcStripePruning } from './statistics.js';
import type { OrcStream } from './row-groups.js';
import type { OrcStringDictionary } from './column-cache.js';
import { assertMagic, MAGIC, orcLayout, readTail } from './file-tail.js';
import { reportFileLayout, resolveOrcProjection } from './projection.js';
import { columnCacheFile } from './column-cache.js';
import {
  statisticRanges,
  rowWindows,
  windowPositions,
  windowStreams,
} from './row-windows.js';
import { stripeColumns } from './stripe-streams.js';
import {
  largeStripeBatches,
  maximumEagerStripeRows,
} from './column-reader.js';

function bufferedStripeMatches(
  bytes: Buffer,
  tail: OrcTail,
  ordinal: number,
  rows: bigint,
  pruning: OrcStripePruning | undefined,
  encrypted: ReturnType<typeof statisticRanges>,
  keys: StripeKeys | undefined,
  resolve: ReturnType<typeof orcKeyCache>,
): boolean {
  const match = stripeMatches(tail, ordinal, rows, pruning, encrypted, keys);
  let step = match.next();
  while (!step.done) {
    const { range, keys: requests } = step.value;
    let result: StripeStatisticsInput | undefined;
    try {
      const cipher = resolveOrcKeysSync(requests, resolve);
      if (cipher) {
        result = {
          bytes: bytes.subarray(range.offset, range.offset + range.length),
          cipher,
        };
      }
    } catch {
      // Data streams remain readable when optional stripe statistics fail.
    }
    step = match.next(result);
  }
  return step.value;
}

function* bufferedStripeBatches(
  bytes: Buffer,
  settings: OrcStripeRead,
  keys: StripeKeys | undefined,
  pruning: OrcStripePruning | undefined,
): Generator<RowBatch, void, unknown> {
  const { tail, stripe, schema, projection, needed } = settings;
  const footerStart = stripe.offset + stripe.streamLength;
  const columns = stripeColumns(
    tail,
    stripe,
    bytes.subarray(footerStart, footerStart + stripe.footerLength),
    keys,
  );
  const read = (stream: OrcStream): Buffer =>
    bytes.subarray(stream.offset, stream.offset + stream.length);
  if (stripe.count > maximumEagerStripeRows) {
    const streams = new Map(
      stripeDataStreams(columns.streams, needed)
        .map((stream) => [stream.key, read(stream)]),
    );
    yield* largeStripeBatches(
      tail, columns, streams, schema.fields, stripe.count, projection,
    );
    return;
  }
  const windows = rowWindows(tail, stripe, columns, needed, pruning);
  let plan = windows.next();
  while (!plan.done) {
    plan = windows.next(read(plan.value));
  }
  const readStripe = () => {
    const streams = new Map(
      columns.streams.map((stream) => [stream.key, read(stream)]),
    );
    return stripeRecordReader(settings, columns, streams);
  };
  if (!plan.value || !pruning) {
    yield readStripe()();
    return;
  }
  const dictionaries = new Map<number, OrcStringDictionary>();
  let wholeStripe: ReturnType<typeof readStripe> | undefined;
  for (const window of windowPositions(
    plan.value,
    stripe.count,
    (count) => pruning.predicate.onSkip(count),
  )) {
    if (!wholeStripe) {
      let rows: RowBatch | undefined;
      try {
        const ranges = windowStreams(
          columns.streams,
          needed,
          window.seek,
        );
        const streams = new Map(
          ranges.map((stream) => [stream.key, read(stream)]),
        );
        rows = stripeWindowBatch(
          settings, columns, streams, window, dictionaries,
        );
      } catch (error) {
        if (getIcebergErrorCode(error) === 'DATA_SIZE_LIMIT') {
          throw error;
        }
        /* An unusable seek leaves the full stripe available. */
      }
      if (rows) {
        yield rows;
        continue;
      }
    }
    yield (wholeStripe ??= readStripe())(window.start, window.end);
  }
}

function* bufferedStripes(
  bytes: Buffer,
  read: Omit<OrcStripeRead, 'stripe'>,
  layout: OrcLayout,
  predicate: OrcReadProjection['orcPruning'],
  resolve: ReturnType<typeof orcKeyCache>,
): Generator<RowBatch, void, unknown> {
  const { tail, schema, projection, needed, cacheFile } = read;
  const pruning = stripePruning(tail, schema, projection, predicate);
  const statistics = publicStripeStatistics(layout, pruning);
  if (statistics) {
    try {
      const { offset, length } = statistics;
      statistics.pruning.setPublicStatistics(
        bytes.subarray(offset, offset + length),
      );
    } catch {
      // Continue with any usable encrypted statistics.
    }
  }
  const encrypted = statisticRanges(tail, layout, pruning);
  for (const [ordinal, stripe] of tail.stripes.entries()) {
    const requests = stripeKeyRequests(tail, stripe, needed, projection.orc);
    const keys = requests && resolveOrcKeysSync(requests, resolve);
    if (!bufferedStripeMatches(
      bytes, tail, ordinal, BigInt(stripe.count),
      pruning, encrypted, keys, resolve,
    )) {
      continue;
    }
    yield* bufferedStripeBatches(
      bytes,
      { tail, stripe, schema, projection, needed, cacheFile },
      keys,
      pruning,
    );
  }
}

export function decodeOrcBatches(
  input: Uint8Array,
  requested: Schema,
  projection: OrcReadProjection = {},
  local?: LocalReadIdentity,
): Iterable<RowBatch, unknown, unknown> {
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  assertMagic(bytes.subarray(0, MAGIC.length));
  const layout = orcLayout(bytes, bytes.length);
  const inspect =
    projection.onFileLayout !== undefined &&
    projection.includeColumnSizes !== false;
  const predicate = projection.orcPruning;
  const keyProvider = projection.orc?.keyProvider;
  const tail = readTail(
    bytes.subarray(
      layout.footerOffset,
      layout.footerOffset + layout.footerLength,
    ),
    layout,
    inspect,
    predicate !== undefined && keyProvider !== undefined,
    orcReadLimits(projection.readLimits),
  );
  const encryption = tail.encryption;
  const { schema, needed } = resolveOrcProjection(tail, requested, projection);
  const layoutKeys =
    inspect && encryption && keyProvider ? orcKeyCache(keyProvider) : undefined;
  const sizes =
    layoutKeys &&
    encryption &&
    resolveOrcKeysSync(
      encryptedColumnSizes(
        encryption,
        tail.stripes.length,
        needed,
        tail,
      ),
      layoutKeys,
    );
  reportFileLayout(tail, projection, sizes);
  if (schema === null) {
    return [];
  }
  const cacheFile = columnCacheFile(tail, local);
  return {
    [Symbol.iterator]() {
      return bufferedStripes(
        bytes,
        { tail, schema, projection, needed, cacheFile },
        layout,
        predicate,
        layoutKeys ?? orcKeyCache(keyProvider),
      );
    },
  };
}

export type OrcBufferReadOptions = OrcReadProjection<OrcReadLimitOptions>;

export function decodeOrc(
  input: Uint8Array,
  requested: SchemaInput,
  projection: OrcBufferReadOptions = {},
): Iterable<Row, unknown, unknown> {
  projection = captureReadLimits(projection);
  const batches = decodeOrcBatches(input, cloneSchema(requested), projection);
  return {
    *[Symbol.iterator](): Generator<Row, void, unknown> {
      for (const batch of batches) {
        yield* batch;
      }
    },
  };
}
