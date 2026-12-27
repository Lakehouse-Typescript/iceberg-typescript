import { IcebergError } from '../errors.js';
import { asLong } from '../metadata/schema/values.js';
import type { LongLike } from '../metadata/types.js';
import { countByteBits, setBit } from '../rows/validity-bitmap.js';
import { CONTAINER_SIZE } from './roaring-bitmap.js';

// A growing JS Set costs more than the 8 KiB bitset well before the
// portable Roaring format switches from array to bitset on disk.
const sparseLimit = 512;

export class PositionContainer {
  private data: Set<number> | Buffer = new Set();
  size = 0;

  constructor(readonly key: number) {}

  add(low: number): boolean {
    const data = this.data;
    if (data instanceof Set) {
      data.add(low);
      if (data.size === this.size) {
        return false;
      }
      if (data.size > sparseLimit) {
        const bits = Buffer.alloc(CONTAINER_SIZE / 8);
        for (const value of data) {
          setBit(bits, value);
        }
        this.data = bits;
      }
    } else {
      const index = low >>> 3;
      const byte = data.readUInt8(index);
      const mask = 1 << (low & 7);
      if (byte & mask) {
        return false;
      }
      data[index] = byte | mask;
    }
    this.size++;
    return true;
  }

  get bits(): Buffer | undefined {
    return this.data instanceof Set ? undefined : this.data;
  }

  runCount(): number {
    if (this.size === CONTAINER_SIZE) {
      return 1;
    }
    const data = this.data;
    let count = 0;
    if (data instanceof Set) {
      for (const value of data) {
        if (!data.has(value - 1)) {
          count++;
        }
      }
    } else {
      // Count set bits with a clear predecessor, including across bytes.
      let carry = 0;
      for (const byte of data) {
        count += countByteBits(byte & ~((byte << 1) | carry));
        carry = byte >>> 7;
      }
    }
    return count;
  }

  *values(): IterableIterator<number, void, unknown> {
    const data = this.data;
    if (data instanceof Set) {
      yield* [...data].sort((a, b) => a - b);
      return;
    }
    for (let i = 0; i < data.length; i++) {
      let bits = data.readUInt8(i);
      while (bits) {
        yield (i << 3) + (31 - Math.clz32(bits & -bits));
        bits &= bits - 1;
      }
    }
  }
}

/** Unique physical positions, ordered by their upper 47 bits then low 16. */
export class PositionSet {
  private readonly containers = new Map<number, PositionContainer>();
  size = 0;
  max = -1n;

  static from(input: Iterable<LongLike, unknown, unknown>): PositionSet {
    if (input instanceof PositionSet) {
      return input;
    }
    const positions = new PositionSet();
    for (const value of input) {
      positions.add(value);
    }
    return positions;
  }

  add(item: LongLike): void {
    const position = asLong(item, 'row position');
    if (position < 0n) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Deletion vector positions must be nonnegative',
      );
    }
    // Split before converting to numbers so all signed long positions fit.
    const key = Number(position >> 16n);
    let container = this.containers.get(key);
    if (!container) {
      container = new PositionContainer(key);
      this.containers.set(key, container);
    }
    if (container.add(Number(position & 0xffffn))) {
      this.size++;
      if (position > this.max) {
        this.max = position;
      }
    }
  }

  orderedContainers(): PositionContainer[] {
    return [...this.containers.values()].sort((a, b) => a.key - b.key);
  }

  *[Symbol.iterator](): IterableIterator<bigint, void, unknown> {
    for (const container of this.orderedContainers()) {
      const prefix = BigInt(container.key) << 16n;
      for (const low of container.values()) {
        yield prefix | BigInt(low);
      }
    }
  }
}
