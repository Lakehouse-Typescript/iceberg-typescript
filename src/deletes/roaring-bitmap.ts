import { IcebergError } from '../errors.js';
import { countByteBits } from '../rows/validity-bitmap.js';
import { lowerBound } from '../values/binary-search.js';

export const MAX_ARRAY_CARDINALITY = 4096;
export const NO_RUN_COOKIE = 12346;
export const CONTAINER_SIZE = 65536;
export const RUN_COOKIE = 12347;

export interface Container {
  cardinality: number;
  /** Bulk union for dense containers. The caller owns the destination. */
  unionInto?(bits: Buffer): void;
  contains(value: number): boolean;
  positions(start: number, end: number): Iterable<number, unknown, unknown>;
  markRows(
    start: number,
    end: number,
    offset: number,
    mask: Uint8Array,
  ): number;
}

function setRun(bits: Buffer, first: number, last: number): void {
  const from = first >>> 3;
  const to = last >>> 3;
  const left = 0xff << (first & 7);
  const right = 0xff >>> (7 - (last & 7));
  if (from === to) {
    bits[from] = bits.readUInt8(from) | (left & right);
  } else {
    bits[from] = bits.readUInt8(from) | left;
    bits.fill(0xff, from + 1, to);
    bits[to] = bits.readUInt8(to) | right;
  }
}

function sortedContains(
  count: number,
  compare: (i: number) => number,
): boolean {
  let low = 0;
  let high = count - 1;
  while (low <= high) {
    const middle = (low + high) >>> 1;
    const diff = compare(middle);
    if (diff === 0) {
      return true;
    }
    if (diff > 0) {
      high = middle - 1;
    } else {
      low = middle + 1;
    }
  }
  return false;
}

interface DecodedContainer {
  container: Container;
  end: number;
}

export function readBitmap(
  bytes: Buffer,
  start: number,
): { containers: Map<number, Container>; end: number } {
  const cookie = bytes.readUInt32LE(start);
  const run = (cookie & 0xffff) === RUN_COOKIE;
  if (!run && cookie !== NO_RUN_COOKIE) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Roaring bitmap cookie');
  }
  const count = run ? (cookie >>> 16) + 1 : bytes.readUInt32LE(start + 4);
  if (count > CONTAINER_SIZE) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Too many Roaring bitmap containers',
    );
  }
  const flags = start + 4;
  const keys = start + (run ? 4 + Math.ceil(count / 8) : 8);
  const offsets = keys + count * 4;
  const hasOffsets = !run || count >= 4;
  let cursor = offsets + (hasOffsets ? count * 4 : 0);
  if (cursor > bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Roaring bitmap header');
  }
  const containers = new Map<number, Container>();
  let previous = -1;
  for (let i = 0; i < count; i++) {
    const key = bytes.readUInt16LE(keys + i * 4);
    const cardinality = bytes.readUInt16LE(keys + i * 4 + 2) + 1;
    if (key <= previous) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Roaring bitmap key order',
      );
    }
    previous = key;
    if (hasOffsets && cursor - start !== bytes.readUInt32LE(offsets + i * 4)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Roaring bitmap container offset',
      );
    }
    const isRun =
      run && (bytes.readUInt8(flags + (i >> 3)) & (1 << (i & 7))) !== 0;
    const decoded = readContainer(bytes, cursor, cardinality, isRun);
    containers.set(key, decoded.container);
    cursor = decoded.end;
  }
  return { containers, end: cursor };
}

function readContainer(
  bytes: Buffer,
  data: number,
  cardinality: number,
  isRun: boolean,
): DecodedContainer {
  if (isRun) {
    return readRunContainer(bytes, data, cardinality);
  }
  if (cardinality <= MAX_ARRAY_CARDINALITY) {
    return readArrayContainer(bytes, data, cardinality);
  }
  return readBitsetContainer(bytes, data, cardinality);
}

function readRunContainer(
  bytes: Buffer,
  data: number,
  cardinality: number,
): DecodedContainer {
  if (data + 2 > bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Roaring runs');
  }
  const runs = bytes.readUInt16LE(data);
  const endOffset = data + 2 + 4 * runs;
  if (endOffset > bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Roaring runs');
  }
  const ranges = new Uint32Array(runs);
  let previousEnd = 0;
  let total = 0;
  for (let index = 0; index < runs; index++) {
    const from = bytes.readUInt16LE(data + 2 + index * 4);
    const count = bytes.readUInt16LE(data + 4 + index * 4) + 1;
    const end = from + count;
    if (from < previousEnd || end > CONTAINER_SIZE) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Roaring run container');
    }
    // The inclusive end fits in 16 bits, including runs that reach the
    // container boundary.
    ranges[index] = ((end - 1) << 16) | from;
    previousEnd = end;
    total += count;
  }
  if (total !== cardinality) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Roaring run container');
  }
  const rangeAt = <K extends keyof Uint32Array>(
    index: K,
  ): Uint32Array[K] => ranges[index];
  const container: Container = {
    cardinality,
    unionInto(bits) {
      for (const range of ranges) {
        setRun(bits, range & 0xffff, range >>> 16);
      }
    },
    contains: (value) =>
      sortedContains(runs, (index) => {
        const range = rangeAt(index);
        if (value < (range & 0xffff)) {
          return 1;
        }
        if (value > range >>> 16) {
          return -1;
        }
        return 0;
      }),
    markRows(start, end, offset, mask) {
      const firstRun = lowerBound(
        runs,
        (index) => (rangeAt(index) >>> 16) - start,
      );
      let added = 0;
      for (let index = firstRun; index < runs; index++) {
        const range = rangeAt(index);
        const from = range & 0xffff;
        if (from >= end) {
          break;
        }
        const stop = offset + Math.min((range >>> 16) + 1, end);
        for (let row = offset + Math.max(from, start); row < stop; row++) {
          if (!mask[row]) {
            mask[row] = 1;
            added++;
          }
        }
      }
      return added;
    },
    *positions(start, end) {
      const firstRun = lowerBound(
        runs,
        (index) => (rangeAt(index) >>> 16) - start,
      );
      for (let index = firstRun; index < runs; index++) {
        const range = rangeAt(index);
        const from = range & 0xffff;
        if (from >= end) {
          break;
        }
        const stop = Math.min((range >>> 16) + 1, end);
        for (let pos = Math.max(from, start); pos < stop; pos++) {
          yield pos;
        }
      }
    },
  };
  return { container, end: endOffset };
}

function readArrayContainer(
  bytes: Buffer,
  data: number,
  cardinality: number,
): DecodedContainer {
  const endOffset = data + cardinality * 2;
  if (endOffset > bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Roaring array');
  }
  const at = (j: number): number => bytes.readUInt16LE(data + j * 2);
  for (let j = 1; j < cardinality; j++) {
    if (at(j) <= at(j - 1)) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Roaring array order');
    }
  }
  const container: Container = {
    cardinality,
    contains: (value) => sortedContains(cardinality, (j) => at(j) - value),
    markRows(start, end, offset, mask) {
      let added = 0;
      for (
        let index = lowerBound(cardinality, (index) => at(index) - start);
        index < cardinality;
        index++
      ) {
        const value = at(index);
        if (value >= end) {
          break;
        }
        const row = offset + value;
        if (!mask[row]) {
          mask[row] = 1;
          added++;
        }
      }
      return added;
    },
    *positions(start, end) {
      for (
        let j = lowerBound(cardinality, (i) => at(i) - start);
        j < cardinality;
        j++
      ) {
        const value = at(j);
        if (value >= end) {
          break;
        }
        yield value;
      }
    },
  };
  return { container, end: endOffset };
}

function readBitsetContainer(
  bytes: Buffer,
  data: number,
  cardinality: number,
): DecodedContainer {
  const endOffset = data + 8192;
  if (endOffset > bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Roaring bitset');
  }
  const set = (value: number): boolean =>
    Boolean(bytes.readUInt8(data + (value >> 3)) & (1 << (value & 7)));
  let realCount = 0;
  for (let j = data; j < endOffset; j++) {
    realCount += countByteBits(bytes.readUInt8(j));
  }
  if (realCount !== cardinality) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Roaring bitset cardinality',
    );
  }
  const container: Container = {
    cardinality,
    unionInto(bits) {
      for (let i = 0; i < bits.length; i++) {
        bits[i] = bits.readUInt8(i) | bytes.readUInt8(data + i);
      }
    },
    contains: set,
    markRows(start, end, offset, mask) {
      const first = start >>> 3;
      const last = (end - 1) >>> 3;
      let added = 0;
      for (let byte = first; byte <= last; byte++) {
        let bits = bytes.readUInt8(data + byte);
        if (byte === first) {
          bits &= 0xff << (start & 7);
        }
        if (byte === last) {
          bits &= (1 << (((end - 1) & 7) + 1)) - 1;
        }
        const base = offset + (byte << 3);
        while (bits) {
          const row = base + 31 - Math.clz32(bits & -bits);
          if (!mask[row]) {
            mask[row] = 1;
            added++;
          }
          bits &= bits - 1;
        }
      }
      return added;
    },
    *positions(start, end) {
      const first = start >>> 3;
      const last = (end - 1) >>> 3;
      for (let byte = first; byte <= last; byte++) {
        let bits = bytes.readUInt8(data + byte);
        if (byte === first) {
          bits &= 0xff << (start & 7);
        }
        if (byte === last) {
          bits &= (1 << (((end - 1) & 7) + 1)) - 1;
        }
        while (bits) {
          yield (byte << 3) + (31 - Math.clz32(bits & -bits));
          bits &= bits - 1;
        }
      }
    },
  };
  return { container, end: endOffset };
}
