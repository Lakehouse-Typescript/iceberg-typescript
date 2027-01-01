import { captureReadLimits } from '../../io/read/limits.js';
import { requiredValue } from '../../required-value.js';
import type { Row } from '../../rows/index.js';
import type { StripeKeys } from './encryption.js';
import type { OrcTail } from './file-tail.js';
import {
  publicStripeStatistics, stripeDataStreams, stripeKeyRequests, stripeMatches,
  stripePruning, stripeRecordReader, stripeWindowBatch,
} from './stripe-read.js';
import type { OrcStripeRead, StripeStatisticsInput } from './stripe-read.js';
import { bufferRangeFile } from '../../io/files/file-io.js';
import type { LocalReadIdentity } from '../../io/types.js';
import type { BufferRangeFile, RangeFile } from '../../io/files/file-io.js';
import { withRangeReadBudget } from '../../io/read/budget.js';
import type { OrcRowWindow, OrcStream } from './row-groups.js';
import { getIcebergErrorCode, IcebergError } from '../../errors.js';
import { checkOrcStreamLength, orcReadLimits } from '../read-limits.js';
import type { OrcStreamFormat } from '../read-limits.js';
import type { Schema, SchemaInput } from '../../metadata/index.js';
import { cloneSchema } from '../../metadata/schema/schema.js';
import type { OrcReadProjection } from '../../io/read/projection.js';
import type { OrcReadLimitOptions, RangeReadLimitOptions }
  from '../../io/read/limits.js';
import type { RowBatch } from '../../rows/batches.js';
import {
  orcKeyCache,
  resolveOrcKeys,
  encryptedColumnSizes,
} from './encryption.js';
import type { OrcStripePruning } from './statistics.js';
import { rowsFromBatches } from '../../rows/batches.js';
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

async function readStreams(
  file: BufferRangeFile,
  selected: readonly OrcStream[],
  { codec, readLimits }: OrcStreamFormat,
): Promise<Map<number, Buffer>> {
  const result = new Map<number, Buffer>();
  for (let i = 0; i < selected.length;) {
    const first = requiredValue(selected[i], "readStreams selected element");
    checkOrcStreamLength(first.length, codec, readLimits);
    const start = first.offset;
    let end = start + first.length;
    let j = i + 1;
    let next = selected[j];
    while (next?.offset === end) {
      checkOrcStreamLength(next.length, codec, readLimits);
      end += next.length;
      next = selected[++j];
    }
    const bytes = await file.read(start, end - start);
    for (; i < j; i++) {
      const stream = requiredValue(selected[i], "readStreams selected element");
      result.set(
        stream.key,
        bytes.subarray(
          stream.offset - start,
          stream.offset - start + stream.length,
        ),
      );
    }
  }
  return result;
}

async function fileStripeMatches(
  readTailRange: (offset: number, length: number) => Buffer | Promise<Buffer>,
  tail: OrcTail,
  ordinal: number,
  rows: bigint,
  pruning: OrcStripePruning | undefined,
  encrypted: ReturnType<typeof statisticRanges>,
  keys: StripeKeys | undefined,
  resolve: ReturnType<typeof orcKeyCache>,
): Promise<boolean> {
  const match = stripeMatches(tail, ordinal, rows, pruning, encrypted, keys);
  let step = match.next();
  while (!step.done) {
    const { range, keys: requests } = step.value;
    let result: StripeStatisticsInput | undefined;
    try {
      const cipher = await resolveOrcKeys(requests, resolve);
      if (cipher) {
        result = {
          bytes: await readTailRange(range.offset, range.length),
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

async function readWindowStreams(
  source: BufferRangeFile,
  columns: readonly OrcStream[],
  needed: ReadonlyMap<number, boolean>,
  window: OrcRowWindow,
  fixedStreams: Map<number, Buffer>,
  format: OrcStreamFormat,
): Promise<Map<number, Buffer>> {
  const ranges = windowStreams(columns, needed, window.seek);
  const streams = await readStreams(
    source,
    ranges.filter(
      (stream) => stream.length && !fixedStreams.has(stream.key),
    ),
    format,
  );
  for (const [key, bytes] of streams) {
    if (!window.seek.has(key)) {
      fixedStreams.set(key, bytes);
    }
  }
  for (const [key, bytes] of fixedStreams) {
    streams.set(key, bytes);
  }
  return streams;
}

async function* fileStripeBatches(
  source: BufferRangeFile,
  settings: OrcStripeRead,
  keys: StripeKeys | undefined,
  pruning: OrcStripePruning | undefined,
): AsyncGenerator<RowBatch, void, unknown> {
  const { tail, stripe, schema, projection, needed } = settings;
  const { codec, readLimits } = tail;
  checkOrcStreamLength(stripe.footerLength, codec, readLimits);
  const columns = stripeColumns(
    tail,
    stripe,
    await source.read(
      stripe.offset + stripe.streamLength,
      stripe.footerLength,
    ),
    keys,
  );
  const streamsForStripe = () => readStreams(
    source,
    stripeDataStreams(columns.streams, needed),
    tail,
  );
  if (stripe.count > maximumEagerStripeRows) {
    yield* largeStripeBatches(
      tail, columns, await streamsForStripe(), schema.fields, stripe.count,
      projection,
    );
    return;
  }
  const windows = rowWindows(tail, stripe, columns, needed, pruning);
  let plan = windows.next();
  while (!plan.done) {
    const { offset, length } = plan.value;
    let bytes: Buffer | undefined;
    try {
      checkOrcStreamLength(length, codec, readLimits);
      bytes = await source.read(offset, length);
    } catch {}
    plan = windows.next(bytes);
  }
  const readStripe = async () => {
    const streams = await streamsForStripe();
    return stripeRecordReader(settings, columns, streams);
  };
  if (!plan.value || !pruning) {
    yield (await readStripe())();
    return;
  }
  const dictionaries = new Map<number, OrcStringDictionary>();
  const fixedStreams = new Map<number, Buffer>();
  let wholeStripe: Awaited<ReturnType<typeof readStripe>> | undefined;
  for (const window of windowPositions(plan.value, stripe.count, (count) =>
    pruning.predicate.onSkip(count),
  )) {
    if (!wholeStripe) {
      let rows: RowBatch | undefined;
      try {
        const streams = await readWindowStreams(
          source, columns.streams, needed, window, fixedStreams, tail,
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
    yield (wholeStripe ??= await readStripe())(window.start, window.end);
  }
}

async function openOrcFile(
  file: BufferRangeFile,
  requested: Schema,
  projection: OrcReadProjection,
  local: LocalReadIdentity | undefined,
) {
  if (file.size < 5) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC file header');
  }
  const readLimits = orcReadLimits(projection.readLimits);
  const predicate = projection.orcPruning;
  const tailOffset = Math.max(
    0, file.size - (predicate || readLimits ? 256 : 16_384),
  );
  const suffix = await file.read(tailOffset, file.size - tailOffset);
  assertMagic(
    tailOffset
      ? await file.read(0, MAGIC.length)
      : suffix.subarray(0, MAGIC.length),
  );
  const layout = orcLayout(suffix, file.size);
  const readTailRange = (
    offset: number,
    length: number,
  ): Buffer | Promise<Buffer> => {
    checkOrcStreamLength(length, layout.codec, readLimits);
    return offset < tailOffset
      ? file.read(offset, length)
      : suffix.subarray(offset - tailOffset, offset - tailOffset + length);
  };
  const footer = await readTailRange(layout.footerOffset, layout.footerLength);
  const inspect =
    projection.onFileLayout !== undefined &&
    projection.includeColumnSizes !== false;
  const tail = readTail(
    footer,
    layout,
    inspect,
    predicate !== undefined && projection.orc?.keyProvider !== undefined,
    readLimits,
  );
  const encryption = tail.encryption;
  const { schema, needed } = resolveOrcProjection(tail, requested, projection);
  const resolve = orcKeyCache(projection.orc?.keyProvider);
  const sizes =
    inspect && encryption && projection.orc?.keyProvider
      ? await resolveOrcKeys(
          encryptedColumnSizes(
            encryption,
            tail.stripes.length,
            needed,
            tail,
          ),
          resolve,
        )
      : undefined;
  reportFileLayout(tail, projection, sizes);
  if (schema === null) {
    return;
  }
  const cacheFile = columnCacheFile(tail, local);
  const source: BufferRangeFile = tailOffset ? file : orcBufferFile(suffix);
  return {
    tail, layout, schema, needed, resolve, source, readTailRange, cacheFile,
    predicate,
  };
}

export async function* decodeOrcFileBatches(
  file: BufferRangeFile,
  requested: Schema,
  projection: OrcReadProjection = {},
  local?: LocalReadIdentity,
): AsyncGenerator<RowBatch, void, unknown> {
  const read = await openOrcFile(file, requested, projection, local);
  if (!read) {
    return;
  }
  const {
    tail, layout, schema, needed, resolve, source, readTailRange, cacheFile,
    predicate,
  } = read;
  const pruning = stripePruning(tail, schema, projection, predicate);
  const statistics = publicStripeStatistics(layout, pruning);
  if (statistics) {
    try {
      statistics.pruning.setPublicStatistics(
        await readTailRange(statistics.offset, statistics.length),
      );
    } catch {
      // Continue with any usable encrypted statistics.
    }
  }
  const encrypted = statisticRanges(tail, layout, pruning);
  for (const [ordinal, stripe] of tail.stripes.entries()) {
    const requests = stripeKeyRequests(tail, stripe, needed, projection.orc);
    const keys = requests && await resolveOrcKeys(requests, resolve);
    if (!await fileStripeMatches(
      readTailRange, tail, ordinal, BigInt(stripe.count),
      pruning, encrypted, keys, resolve,
    )) {
      continue;
    }
    yield* fileStripeBatches(
      source,
      { tail, stripe, schema, projection, needed, cacheFile },
      keys,
      pruning,
    );
  }
}

export type OrcFileReadOptions =
  OrcReadProjection<OrcReadLimitOptions & RangeReadLimitOptions>;

export function decodeOrcFile(
  file: RangeFile,
  requested: SchemaInput,
  projection: OrcFileReadOptions = {},
): AsyncGenerator<Row, void, unknown> {
  projection = captureReadLimits(projection);
  const bounded = withRangeReadBudget(
    file, projection.readLimits?.inFlightReadBytes,
  );
  return rowsFromBatches(
    decodeOrcFileBatches(
      bufferRangeFile(bounded), cloneSchema(requested), projection,
    ),
  );
}

export function orcBufferFile(input: Uint8Array): BufferRangeFile {
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  return {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
}
