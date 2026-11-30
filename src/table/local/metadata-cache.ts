/**
 * A small process-wide cache of parsed local table metadata, for callers that
 * reopen the same metadata file.
 *
 * Entries are keyed by location and checked against the file's bytes, so a
 * rewritten file is parsed again.
 */
import type { FileIO } from '../../io/file-io.js';
import {
  consumeLocalMetadata,
  isBuiltInLocalRead,
} from '../../io/local/file-io.js';
import type { SmallLocalFile } from '../../io/local/file-io.js';
import { LocalReadCache } from '../../io/local/read-cache.js';
import { gunzipMetadata } from '../../metadata/gzip.js';
import { assertTableUuid, parseMetadata } from '../../metadata/index.js';
import type { ParseMetadataOptions, TableMetadata }
  from '../../metadata/index.js';
import { bytesPerKibibyte, bytesPerMebibyte } from '../../units/bytes.js';

const oversized = Symbol('oversized metadata');
type MetadataEntry =
  | { bytes: Buffer; state: TableMetadata; capture: SmallLocalFile | undefined }
  | typeof oversized
  | null;
const entries = new Map<string, MetadataEntry>();
const entryLimit = 8;
const byteLimit = 128 * bytesPerKibibyte;
const largeByteLimit = bytesPerMebibyte;
let largeMetadata:
  { location: string; bytes: Buffer; state: TableMetadata } | undefined;
// Keep verified bytes for paths that recur after their parsed state is evicted.
const recurringCaptures = new LocalReadCache<SmallLocalFile>(
  bytesPerMebibyte,
  (capture) =>
    capture.bytes.byteLength +
    192 +
    2 * (capture.path.length + capture.fingerprint.length),
);

export function readTableMetadata(
  io: FileIO,
  location: string,
  options?: ParseMetadataOptions,
): Promise<TableMetadata> {
  try {
    const read = io.read;
    const load = () => Promise.resolve(read.call(io, location));
    if (!isBuiltInLocalRead(io, read)) {
      return load().then((bytes) => parseMetadata(bytes, options));
    }
    const cached = entries.get(location);
    // A large entry changes the reader choice. Every open still verifies its
    // bytes.
    const parsed = cached && cached !== oversized ? cached.capture : undefined;
    const previous =
      parsed ??
      (cached === oversized ? undefined : recurringCaptures.get(location));
    function parse(bytes: Uint8Array, capture?: SmallLocalFile): TableMetadata {
      if (
        options?.tableLocation !== undefined || options?.strictSchemaVersion ||
        !Buffer.isBuffer(bytes)
      ) {
        return parseMetadata(bytes, options);
      }
      const table = openLocalMetadataBytes(location, bytes, capture);
      assertTableUuid(table, options?.expectedUuid);
      return table;
    }
    const fallback = () => load().then((bytes) => parse(bytes));
    const request =
      cached !== oversized &&
      largeMetadata?.location !== location &&
      consumeLocalMetadata(
        location,
        previous,
        cached !== undefined || !!previous,
        (capture) => {
          if (!capture) {
            return fallback();
          }
          if (
            !parsed &&
            capture !== previous &&
            (previous ||
              recurringCaptures.repeatedFile(location, capture.fingerprint))
          ) {
            recurringCaptures.set(location, capture);
          }
          return parse(capture.bytes, capture);
        },
      );
    return request || fallback();
  } catch (error) {
    return Promise.reject(error);
  }
}

function remember(location: string, entry: MetadataEntry): void {
  if (entries.size >= entryLimit) {
    const oldest = entries.keys().next();
    if (!oldest.done) {
      entries.delete(oldest.value);
    }
  }
  entries.set(location, entry);
}

function openLocalMetadataBytes(
  location: string,
  bytes: Buffer,
  capture: SmallLocalFile | undefined,
): TableMetadata {
  const large =
    largeMetadata?.location === location ? largeMetadata : undefined;
  if (large) {
    if (large.bytes.equals(bytes)) {
      return { ...large.state };
    }
    largeMetadata = undefined;
  }
  const cached = entries.get(location);
  const seen = entries.delete(location);
  if (
    cached &&
    cached !== oversized &&
    (cached.bytes === bytes || cached.bytes.equals(bytes))
  ) {
    if (capture && capture !== cached.capture) {
      cached.bytes = bytes;
      cached.capture = capture;
    }
    entries.set(location, cached);
    return { ...cached.state };
  }
  const uncompressed = gunzipMetadata(bytes);
  const state = parseMetadata(uncompressed?.toString('utf8') ?? bytes);
  const decodedLength = uncompressed?.byteLength ?? bytes.byteLength;
  if (bytes.length > byteLimit || decodedLength > byteLimit) {
    return rememberLargeMetadata(
      location, bytes, decodedLength, state, seen || large !== undefined,
    );
  }

  if (!seen) {
    // Only retain parsed metadata when a caller opens the same location again.
    remember(location, null);
    return state;
  }
  freezeMetadata(state);
  remember(location, { bytes, state, capture });
  return { ...state };
}

function rememberLargeMetadata(
  location: string,
  bytes: Buffer,
  decodedLength: number,
  state: TableMetadata,
  seen: boolean,
): TableMetadata {
  if (bytes.length > byteLimit) {
    remember(location, oversized);
  } else if (decodedLength <= largeByteLimit) {
    remember(location, null);
  }
  // Use one slot for recurring histories. Both the on-disk and decoded sizes
  // are bounded.
  if (
    seen &&
    bytes.length <= largeByteLimit &&
    decodedLength <= largeByteLimit
  ) {
    freezeMetadata(state);
    largeMetadata = { location, bytes, state };
    return { ...state };
  }
  return state;
}

// Each handle has its own scan caches. Only the parsed metadata is shared.
function freezeMetadata(state: TableMetadata): void {
  const pending: object[] = [state];
  for (let item = pending.pop(); item !== undefined; item = pending.pop()) {
    const children: unknown[] = Object.values(item);
    for (const value of children) {
      if (value && typeof value === 'object') {
        pending.push(value);
      }
    }
    Object.freeze(item);
  }
}
