import { IcebergError } from '../errors.js';
import { crc32 } from 'node:zlib';
import { lowerBound } from '../values/binary-search.js';
import { PositionSet, type PositionContainer } from './position-set.js';
import type { LongLike } from '../metadata/index.js';
import {
  CONTAINER_SIZE,
  MAX_ARRAY_CARDINALITY,
  NO_RUN_COOKIE,
  RUN_COOKIE,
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

// Keep decoded containers private to the implementation. Cached vectors
// can be merged into multiple writers without sharing mutable bitsets.
const decodedContainers = new WeakMap<
  DeletionVector, readonly OrderedContainer[]
>();

export function mergeDeletionVector(
  positions: PositionSet,
  vector: DeletionVector,
): void {
  const ordered = decodedContainers.get(vector);
  if (!ordered) {
    for (const position of vector.positions()) {
      positions.add(position);
    }
    return;
  }
  for (const { key, container } of ordered) {
    positions.mergeContainer(key, container);
  }
}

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
  decodedContainers.set(vector, ordered);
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

interface EncodedContainer {
  positions: PositionContainer;
  runBytes: number;
  ordinaryBytes: number;
  runEncoded: boolean;
}

function selectRunContainers(encoded: EncodedContainer[]): boolean {
  const count = encoded.length;
  const noRunHeaderSize = 8 + count * 8;
  const runHeaderSize = 4 + Math.ceil(count / 8) + count * 4 +
    (count >= 4 ? count * 4 : 0);
  const runHeaderDelta = runHeaderSize - noRunHeaderSize;
  let candidates = encoded.filter(
    (container) => container.runBytes < container.ordinaryBytes,
  );
  if (candidates.length === 0 && count > 0) {
    let smallestDelta = Infinity;
    let smallest: EncodedContainer | undefined;
    for (const container of encoded) {
      const delta = container.runBytes - container.ordinaryBytes;
      if (delta < smallestDelta) {
        smallestDelta = delta;
        smallest = container;
      }
    }
    if (smallest && runHeaderDelta + smallestDelta < 0) {
      candidates = [smallest];
    }
  }
  const containerDelta = candidates.reduce(
    (total, container) => total + container.runBytes - container.ordinaryBytes,
    0,
  );
  const hasRuns = candidates.length > 0 &&
    runHeaderDelta + containerDelta < 0;
  for (const container of candidates) {
    container.runEncoded = hasRuns;
  }
  return hasRuns;
}

function writeBitsetRuns(output: Buffer, offset: number, bits: Buffer): void {
  // XOR each bit with its predecessor to visit only run boundaries. A
  // trailing zero byte closes a run ending at the last position.
  let carry = 0;
  let start = -1;
  for (let i = 0; i <= bits.length; i++) {
    const byte = bits[i] ?? 0;
    let changes = (byte ^ ((byte << 1) | carry)) & 0xff;
    carry = byte >>> 7;
    while (changes) {
      const boundary = (i << 3) + 31 - Math.clz32(changes & -changes);
      if (start < 0) {
        start = boundary;
      } else {
        output.writeUInt16LE(start, offset);
        output.writeUInt16LE(boundary - start - 1, offset + 2);
        offset += 4;
        start = -1;
      }
      changes &= changes - 1;
    }
  }
}

function writeContainer(
  output: Buffer,
  offset: number,
  { positions, runEncoded, runBytes }: EncodedContainer,
): void {
  if (runEncoded) {
    output.writeUInt16LE((runBytes - 2) / 4, offset);
    offset += 2;
    if (positions.size === CONTAINER_SIZE) {
      output.writeUInt16LE(0, offset);
      output.writeUInt16LE(CONTAINER_SIZE - 1, offset + 2);
      return;
    }
    if (positions.bits) {
      writeBitsetRuns(output, offset, positions.bits);
      return;
    }
    let start = -1;
    let previous = -1;
    for (const value of positions.values()) {
      if (start < 0) {
        start = value;
      } else if (value !== previous + 1) {
        output.writeUInt16LE(start, offset);
        output.writeUInt16LE(previous - start, offset + 2);
        offset += 4;
        start = value;
      }
      previous = value;
    }
    output.writeUInt16LE(start, offset);
    output.writeUInt16LE(previous - start, offset + 2);
  } else if (positions.size <= MAX_ARRAY_CARDINALITY) {
    for (const value of positions.values()) {
      output.writeUInt16LE(value, offset);
      offset += 2;
    }
  } else {
    const bits = positions.bits;
    if (!bits) {
      throw new IcebergError('CORRUPT_DATA', 'Missing Roaring bitset');
    }
    output.set(bits, offset);
  }
}

function encodeBitmap(encoded: EncodedContainer[]): Buffer {
  const count = encoded.length;
  const hasRuns = selectRunContainers(encoded);
  const flagsSize = hasRuns ? Math.ceil(count / 8) : 0;
  const keys = hasRuns ? 4 + flagsSize : 8;
  const offsets = keys + count * 4;
  const hasOffsets = !hasRuns || count >= 4;
  const headerSize = offsets + (hasOffsets ? count * 4 : 0);
  const payloadSize = encoded.reduce(
    (size, item) =>
      size + (item.runEncoded ? item.runBytes : item.ordinaryBytes),
    0,
  );
  const output = Buffer.alloc(headerSize + payloadSize);
  if (hasRuns) {
    output.writeUInt32LE(RUN_COOKIE + (count - 1) * 0x10000);
  } else {
    output.writeUInt32LE(NO_RUN_COOKIE);
    output.writeUInt32LE(count, 4);
  }

  let cursor = headerSize;
  for (const [index, container] of encoded.entries()) {
    const { positions, runEncoded } = container;
    if (runEncoded) {
      const flag = 4 + (index >> 3);
      output[flag] = (output[flag] ?? 0) | (1 << (index & 7));
    }
    const entry = keys + index * 4;
    output.writeUInt16LE(positions.key & 0xffff, entry);
    output.writeUInt16LE(positions.size - 1, entry + 2);
    if (hasOffsets) {
      output.writeUInt32LE(cursor, offsets + index * 4);
    }

    writeContainer(output, cursor, container);
    cursor += runEncoded ? container.runBytes : container.ordinaryBytes;
  }
  return output;
}

export function encodeDeletionVector(
  positions: Iterable<LongLike, unknown, unknown>,
): { bytes: Buffer; cardinality: bigint } {
  // Internal row changes already collected the positions in this form.
  const values = PositionSet.from(positions);
  const header = Buffer.alloc(16);
  header.set(DV_MAGIC, 4);
  const chunks: Buffer[] = [header];
  let bitmapCount = 0;
  let high = -1;
  let group: EncodedContainer[] = [];
  for (const container of values.orderedContainers()) {
    const next = Math.floor(container.key / CONTAINER_SIZE);
    if (next !== high) {
      if (group.length) {
        chunks.push(encodeBitmap(group));
        group = [];
      }
      high = next;
      bitmapCount++;
      const key = Buffer.alloc(4);
      key.writeUInt32LE(high);
      chunks.push(key);
    }
    group.push({
      positions: container,
      runBytes: 2 + container.runCount() * 4,
      ordinaryBytes: Math.min(container.size * 2, CONTAINER_SIZE / 8),
      runEncoded: false,
    });
  }
  if (group.length) {
    chunks.push(encodeBitmap(group));
  }
  header.writeBigUInt64LE(BigInt(bitmapCount), 8);
  chunks.push(Buffer.alloc(4));
  const bytes = Buffer.concat(chunks);
  bytes.writeUInt32BE(bytes.length - 8);
  bytes.writeUInt32BE(crc32(bytes.subarray(4, -4)), bytes.length - 4);
  return { bytes, cardinality: BigInt(values.size) };
}
