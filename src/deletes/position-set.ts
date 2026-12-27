import { IcebergError } from '../errors.js';
import { asLong } from '../metadata/schema/values.js';
import type { LongLike } from '../metadata/types.js';
import { countByteBits, setBit } from '../rows/validity-bitmap.js';
import { CONTAINER_SIZE, type Container } from './roaring-bitmap.js';

// A growing JS Set costs more than the 8 KiB bitset well before the
// portable Roaring format switches from array to bitset on disk.
const sparseLimit = 512;

export class PositionContainer {
  private data: Set<number> | Buffer = new Set();
  size = 0;

  constructor(readonly key: number) {}

  private ensureBits(): Buffer {
    if (this.data instanceof Set) {
      const bits = Buffer.alloc(CONTAINER_SIZE / 8);
      for (const value of this.data) {
        setBit(bits, value);
      }
      this.data = bits;
    }
    return this.data;
  }

  add(low: number): boolean {
    const data = this.data;
    if (data instanceof Set) {
      data.add(low);
      if (data.size === this.size) {
        return false;
      }
      if (data.size > sparseLimit) {
        this.ensureBits();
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

  // Return a high-water mark for this merge. The caller also keeps the
  // previous maximum, so the sparse path only needs the last input value.
  merge(source: Container): number {
    if (source.cardinality <= sparseLimit || !source.unionInto) {
      let last = -1;
      for (const low of source.positions(0, CONTAINER_SIZE)) {
        this.add(low);
        last = low;
      }
      return last;
    }

    const bits = this.ensureBits();
    source.unionInto(bits);
    if (this.size === 0 || source.cardinality === CONTAINER_SIZE) {
      this.size = source.cardinality;
    } else {
      let total = 0;
      for (let i = 0; i < bits.length; i++) {
        total += countByteBits(bits.readUInt8(i));
      }
      this.size = total;
    }
    let last = bits.length - 1;
    while (!bits.readUInt8(last)) {
      last--;
    }
    return (last << 3) + 31 - Math.clz32(bits.readUInt8(last));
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
    const container = this.container(key);
    if (container.add(Number(position & 0xffffn))) {
      this.size++;
      if (position > this.max) {
        this.max = position;
      }
    }
  }

  mergeContainer(key: number, source: Container): void {
    const container = this.container(key);
    const before = container.size;
    const last = container.merge(source);
    this.size += container.size - before;
    const position = (BigInt(key) << 16n) | BigInt(last);
    if (position > this.max) {
      this.max = position;
    }
  }

  private container(key: number): PositionContainer {
    let container = this.containers.get(key);
    if (!container) {
      container = new PositionContainer(key);
      this.containers.set(key, container);
    }
    return container;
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
