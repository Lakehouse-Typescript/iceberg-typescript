import { setBit } from '../rows/validity-bitmap.js';
import {
  denseLookupSpanPerMember,
  maxDenseBitmapSpan,
  minimumDenseLookupMembers,
} from '../values/lookup-limits.js';

/** Shared by the row and column readers of a single integer delete key. */
export class Int32KeySet {
  private readonly sparse = new Set<number>();
  private bits = new Uint8Array(0);
  private start = 0;
  private min = Infinity;
  private max = -Infinity;
  private size = 0;

  has(value: number | bigint): boolean {
    if (typeof value !== 'number' || (value | 0) !== value) {
      return false;
    }
    const index = (value >> 3) - this.start;
    if (index < 0 || index >= this.bits.length) {
      return this.sparse.has(value);
    }
    return ((this.bits[index] ?? 0) & (1 << (value & 7))) !== 0;
  }

  /** Called after the caller has reserved space for a distinct key. */
  addNew(value: number): void {
    this.size++;
    // Use signed byte coordinates so negative IDs stay adjacent to zero.
    const byte = value >> 3;
    const index = byte - this.start;
    if (index >= 0 && index < this.bits.length) {
      setBit(this.bits, value - this.start * 8);
      return;
    }
    this.sparse.add(value);
    this.min = Math.min(this.min, byte);
    this.max = Math.max(this.max, byte);

    // Reconsider sparse keys only when their count doubles. An outlier
    // must never force a bitmap spanning the entire signed integer space.
    const count = this.sparse.size;
    if (count >= minimumDenseLookupMembers && (count & (count - 1)) === 0) {
      this.compact();
    }
  }

  private compact(): void {
    const span = this.max - this.min + 1;
    const cap = maxDenseBitmapSpan / 8;
    const limit = Math.min(cap, this.size * denseLookupSpanPerMember / 8);
    // Grow geometrically even for keys right at the density threshold.
    if (span > limit || limit < Math.min(cap, this.bits.length * 2)) {
      return;
    }

    // Leave room on both sides for ascending and descending input.
    const length = Math.min(span * 2, limit);
    const start = this.min - Math.floor((length - span) / 2);
    const bits = new Uint8Array(length);
    if (this.bits.length) {
      bits.set(this.bits, this.start - start);
    }
    for (const value of this.sparse) {
      setBit(bits, value - start * 8);
    }
    this.sparse.clear();
    this.bits = bits;
    this.start = start;
    this.min = start;
    this.max = start + length - 1;
  }
}
