import type { Schema } from '../../metadata/index.js';
import type { OrcReadProjection } from '../../io/read-projection.js';
import type { OrcLayout, OrcTail, StripeInfo } from './file-tail.js';
import { Stream } from '../schema.js';
import type { StripeKeys } from './encryption.js';
import {
  decryptOrcStream, selectStripeKeys, stripeStatisticsCipher,
} from './encryption.js';
import type { statisticRanges } from './row-windows.js';
import { OrcStripePruning } from './statistics.js';
import { checkOrcStreamLength } from '../read-limits.js';

import type { OrcRowWindow, OrcStream, OrcStripeColumns }
  from './row-groups.js';
import type { OrcStringDictionary } from './column-cache.js';
import { ColumnReader } from './column-reader.js';

export function stripeDataStreams(
  streams: readonly OrcStream[],
  needed: ReadonlyMap<number, boolean>,
): OrcStream[] {
  return streams.filter((stream) => stream.length && needed.has(stream.column));
}

function stripeCacheKey(
  file: string | undefined,
  stripe: StripeInfo,
): string | undefined {
  return file === undefined ? undefined : file + '/' + stripe.offset;
}

export interface OrcStripeRead {
  tail: OrcTail;
  stripe: StripeInfo;
  schema: Schema;
  projection: OrcReadProjection;
  needed: ReadonlyMap<number, boolean>;
  cacheFile: string | undefined;
}

export function stripePruning(
  tail: OrcTail,
  schema: Schema,
  projection: OrcReadProjection,
  predicate: OrcReadProjection['orcPruning'],
): OrcStripePruning | undefined {
  return predicate && new OrcStripePruning(
    tail.types,
    schema,
    predicate,
    projection.identity,
    tail,
    tail.stripes.length,
    tail.encryption,
  );
}

export function publicStripeStatistics(
  layout: OrcLayout,
  pruning: OrcStripePruning | undefined,
) {
  const offset = layout.metadataOffset;
  const length = layout.footerOffset - offset;
  if (pruning?.usesPublicStatistics && length > 0) {
    return { offset, length, pruning };
  }
}

export function stripeKeyRequests(
  { encryption }: OrcTail,
  stripe: StripeInfo,
  needed: ReadonlyMap<number, boolean>,
  options: OrcReadProjection['orc'],
): ReturnType<typeof selectStripeKeys> | undefined {
  if (stripe.encryption && encryption) {
    return selectStripeKeys(encryption, stripe.encryption, needed, options);
  }
}

interface StripeStatisticsRead {
  range: { offset: number; length: number };
  keys: ReturnType<typeof stripeStatisticsCipher>;
}

export function stripeRecordReader(
  { tail, stripe, schema, projection, cacheFile }: OrcStripeRead,
  columns: OrcStripeColumns,
  streams: Map<number, Buffer>,
) {
  return new ColumnReader(
    tail, columns, streams, undefined, undefined,
    stripeCacheKey(cacheFile, stripe),
  ).recordBatches(0, schema.fields, stripe.count, projection);
}

export function stripeWindowBatch(
  { tail, schema, projection }: OrcStripeRead,
  columns: OrcStripeColumns,
  streams: Map<number, Buffer>,
  window: OrcRowWindow,
  dictionaries: Map<number, OrcStringDictionary>,
) {
  return new ColumnReader(
    tail, columns, streams, window.seek, dictionaries,
  ).recordBatches(0, schema.fields, window.end - window.start, projection)();
}

export interface StripeStatisticsInput {
  bytes: Buffer;
  cipher: Parameters<typeof decryptOrcStream>[3];
}

export function* stripeMatches(
  tail: OrcTail,
  ordinal: number,
  rows: bigint,
  pruning: OrcStripePruning | undefined,
  encrypted: ReturnType<typeof statisticRanges>,
  keys: StripeKeys | undefined,
): Generator<StripeStatisticsRead, boolean, StripeStatisticsInput | undefined> {
  if (!pruning) {
    return true;
  }
  if (!pruning.mightMatch(ordinal, rows, keys)) {
    pruning.predicate.onSkip(rows);
    return false;
  }
  let loaded = false;
  const encryption = tail.encryption;
  if (encrypted && keys && encryption) {
    for (const { variant, column, range } of pruning.encryptedReads(
      keys, encrypted,
    )) {
      loaded = true;
      try {
        const result = yield {
          range,
          keys: stripeStatisticsCipher(
            encryption, variant, tail.stripes.length,
          ),
        };
        if (result) {
          checkOrcStreamLength(
            result.bytes.length, tail.codec, tail.readLimits,
          );
        }
        const data = result && decryptOrcStream(
          result.bytes, column, Stream.StripeStatistics, result.cipher,
        );
        pruning.setEncryptedStatistics(variant, column, data);
      } catch {
        pruning.setEncryptedStatistics(variant, column);
      }
    }
  }
  if (loaded && !pruning.mightMatch(ordinal, rows, keys)) {
    pruning.predicate.onSkip(rows);
    return false;
  }
  return true;
}
