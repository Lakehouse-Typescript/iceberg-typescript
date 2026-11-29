import { IcebergError } from '../errors.js';
import { crc32 } from 'node:zlib';
import { lowerBound } from '../values/binary-search.js';
import { asLong } from '../metadata/index.js';
import type { LongLike } from '../metadata/index.js';
import {
  CONTAINER_SIZE,
  MAX_ARRAY_CARDINALITY,
  NO_RUN_COOKIE,
  readBitmap,
} from './roaring-bitmap.js';
import type { Container } from './roaring-bitmap.js';
import { vectorMaskReaders } from './vector-mask.js';

const DV_MAGIC = Buffer.from([0xd1, 0xd3, 0x39, 0x64]);
const POSITION_LIMIT = 1n << 63n;

export interface DeletionVector {
  cardinality: bigint;
  has(position: bigint): boolean;
  /** Iterates positions from the inclusive start to the exclusive end. */
  positions(start?: bigint, end?: bigint): Iterable<bigint, unknown, unknown>;
}

export function validateDeletionVectorPositions(
  vector: DeletionVector,
  recordCount: bigint,
): void {
  for (const position of vector.positions(recordCount)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Deletion vector position out of range: ${position}`,
    );
  }
}

type OrderedContainer = { key: number; container: Container };

function deletionVector(
  containers: ReadonlyMap<number, Container>,
  ordered: readonly OrderedContainer[],
  cardinality: bigint,
): DeletionVector {
  function* containerSpans(
    start: bigint,
    end: bigint,
  ): Iterable<
    { key: number; container: Container; start: number; end: number },
    unknown,
    unknown
  > {
    if (start < 0n) {
      start = 0n;
    }
    if (end > POSITION_LIMIT) {
      end = POSITION_LIMIT;
    }
    if (start >= end) {
      return;
    }
    const first = Number(start >> 16n);
    const last = Number((end - 1n) >> 16n);
    const from = Number(start & 0xffffn);
    const to = Number((end - 1n) & 0xffffn) + 1;
    const firstIndex = lowerBound(ordered.length, (index) => {
      const entry = ordered[index];
      if (!entry) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Roaring container index',
        );
      }
      return entry.key - first;
    });
    for (let index = firstIndex; ; index++) {
      const entry = ordered[index];
      if (!entry || entry.key > last) {
        break;
      }
      yield {
        ...entry,
        start: entry.key === first ? from : 0,
        end: entry.key === last ? to : CONTAINER_SIZE,
      };
    }
  }
  const vector: DeletionVector = {
    cardinality,
    has(position) {
      if (position < 0n || position >= POSITION_LIMIT) {
        return false;
      }
      return (
        containers
          .get(Number(position >> 16n))
          ?.contains(Number(position & 0xffffn)) ?? false
      );
    },
    *positions(start = 0n, end = POSITION_LIMIT) {
      for (const span of containerSpans(start, end)) {
        const prefix = BigInt(span.key) << 16n;
        for (const low of span.container.positions(span.start, span.end)) {
          yield prefix | BigInt(low);
        }
      }
    },
  };
  vectorMaskReaders.set(vector, (start, mask) => {
    let added = 0;
    for (const span of containerSpans(start, start + BigInt(mask.length))) {
      const { key, container, start: from, end } = span;
      const offset = Number((BigInt(key) << 16n) - start);
      added += container.markRows(from, end, offset, mask);
    }
    return added;
  });
  return vector;
}

export function decodeDeletionVector(input: Uint8Array): DeletionVector {
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  if (
    bytes.length < 20 ||
    !bytes.subarray(4, 8).equals(DV_MAGIC) ||
    bytes.readUInt32BE(0) !== bytes.length - 8
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid deletion vector header');
  }
  if (crc32(bytes.subarray(4, -4)) !== bytes.readUInt32BE(bytes.length - 4)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid deletion vector checksum');
  }
  const data = bytes.subarray(8, -4);
  const count = data.readBigUInt64LE(0);
  if (count > BigInt(Math.floor((data.length - 8) / 12))) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated deletion vector bitmaps');
  }
  let next = 8;
  let previous = -1;
  let cardinality = 0n;
  const containers = new Map<number, Container>();
  const ordered: OrderedContainer[] = [];
  for (let i = 0; i < Number(count); i++) {
    if (next + 12 > data.length) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Truncated deletion vector bitmap',
      );
    }
    const high = data.readUInt32LE(next);
    if (high <= previous || high > 0x7fffffff) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid deletion vector bitmap key',
      );
    }
    const bitmap = readBitmap(data, next + 4);
    for (const [key, container] of bitmap.containers) {
      const index = high * CONTAINER_SIZE + key;
      containers.set(index, container);
      ordered.push({ key: index, container });
      cardinality += BigInt(container.cardinality);
    }
    previous = high;
    next = bitmap.end;
  }
  if (next !== data.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected bytes after deletion vector',
    );
  }
  return deletionVector(containers, ordered, cardinality);
}

function encodeBitmap(positions: number[]): Buffer {
  const containers = new Map<number, number[]>();
  for (const position of positions) {
    const key = position >>> 16;
    const low = containers.get(key) ?? [];
    low.push(position & 0xffff);
    containers.set(key, low);
  }
  const header = Buffer.alloc(8 + containers.size * 8);
  header.writeUInt32LE(NO_RUN_COOKIE);
  header.writeUInt32LE(containers.size, 4);
  let cursor = header.length;
  let i = 0;
  const chunks = [header];
  for (const [key, values] of containers) {
    header.writeUInt16LE(key, 8 + i * 4);
    header.writeUInt16LE(values.length - 1, 10 + i * 4);
    header.writeUInt32LE(cursor, 8 + containers.size * 4 + i * 4);
    const payload = Buffer.alloc(
      values.length <= MAX_ARRAY_CARDINALITY ? 2 * values.length : 8192,
    );
    if (values.length <= MAX_ARRAY_CARDINALITY) {
      values.forEach((value, j) => payload.writeUInt16LE(value, j * 2));
    } else {
      for (const value of values) {
        const byte = value >> 3;
        payload[byte] = payload.readUInt8(byte) | (1 << (value & 7));
      }
    }
    chunks.push(payload);
    cursor += payload.length;
    i++;
  }
  return Buffer.concat(chunks, cursor);
}

export function encodeDeletionVector(
  positions: Iterable<LongLike, unknown, unknown>,
): { bytes: Buffer; cardinality: bigint } {
  const unique = new Set<bigint>();
  for (const item of positions) {
    const position = asLong(item, 'row position');
    if (position < 0n) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Deletion vector positions must be nonnegative',
      );
    }
    unique.add(position);
  }
  const sorted = [...unique].sort((a, b) => {
    if (a < b) {
      return -1;
    }
    if (a > b) {
      return 1;
    }
    return 0;
  });
  const buckets = new Map<number, number[]>();
  for (const position of sorted) {
    const key = Number(position >> 32n);
    const lows = buckets.get(key) ?? [];
    lows.push(Number(position & 0xffffffffn));
    buckets.set(key, lows);
  }
  const count = Buffer.alloc(8);
  count.writeBigUInt64LE(BigInt(buckets.size));
  const chunks: Buffer[] = [DV_MAGIC, count];
  for (const [high, lows] of buckets) {
    const key = Buffer.alloc(4);
    key.writeUInt32LE(high);
    chunks.push(key, encodeBitmap(lows));
  }
  const data = Buffer.concat(chunks);
  const size = Buffer.alloc(4);
  const checksum = Buffer.alloc(4);
  size.writeUInt32BE(data.length);
  checksum.writeUInt32BE(crc32(data));
  return {
    bytes: Buffer.concat([size, data, checksum]),
    cardinality: BigInt(sorted.length),
  };
}
