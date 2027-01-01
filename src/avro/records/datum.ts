import { IcebergError } from '../../errors.js';
import { WireCursor } from '../container/wire-cursor.js';
import { MAX_BLOCK_BYTES } from '../container/block-codecs.js';
import { checkReadLimit, checkWriteLimit } from '../../io/read/limits.js';
import { decodeAvroText } from '../text.js';

export const maxAvroCollectionItems = 1_000_000;

export class AvroCollectionBudget {
  items = 0;

  constructor(private readonly limit: number) {}

  take(count: number): void {
    const items = this.items + count;
    checkWriteLimit(items, this.limit, 'Avro collection item', 'items');
    this.items = items;
  }
}

export interface EncodedAvroDatum {
  bytes: Buffer;
  collectionItems: number;
}

export class AvroCursor extends WireCursor {
  outerRecord?: Record<string, unknown>;
  innerRecord?: Record<string, unknown>;

  constructor(
    readonly buf: Buffer,
    pos = 0,
    private collectionItems = maxAvroCollectionItems,
  ) {
    super(buf, undefined, pos);
  }

  collectionBlockCount(): bigint | number {
    const first = this.buf[this.pos];
    if (first !== undefined && first < 128) {
      this.pos++;
      return (first >>> 1) ^ -(first & 1);
    }
    return this.long();
  }

  countCollectionItems(count: bigint | number): number {
    checkReadLimit(
      count, this.collectionItems, 'Avro collection item', 'items',
      'avroCollectionItems',
    );
    const allowed = Number(count);
    this.collectionItems -= allowed;
    return allowed;
  }

  resetCollectionItems(limit = maxAvroCollectionItems): void {
    this.collectionItems = limit;
  }

  isValid(): boolean {
    return this.pos <= this.buf.length;
  }

  skipIf(test: (cursor: AvroCursor) => boolean): boolean {
    const { offset, collectionItems } = this;
    try {
      if (test(this)) {
        return true;
      }
    } catch (error) {
      if (!(error instanceof IcebergError)) {
        throw error;
      }
      // Let the ordinary reader report the error in field order.
    }
    this.offset = offset;
    this.collectionItems = collectionItems;
    return false;
  }

  readLong(): number {
    const first = this.buf[this.pos];
    if (first !== undefined && first < 128) {
      this.pos++;
      return (first >>> 1) ^ -(first & 1);
    }
    const value = Number(this.long());
    if (!Number.isSafeInteger(value)) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Avro length or index');
    }
    return value;
  }

  readString(): string {
    const length = this.readLong();
    const start = this.skip(length);
    return decodeAvroText(this.buf.subarray(start, start + length));
  }

  readBytes(): Buffer {
    return this.binary(this.readLong());
  }

  skipString(): void {
    this.skipBytes();
  }

  skipBytes(): void {
    this.skip(this.readLong());
  }
}

export class AvroWriter {
  private buffer = Buffer.allocUnsafe(128);
  private length = 0;
  private recordLimit = MAX_BLOCK_BYTES;
  private readonly collections: AvroCollectionBudget;

  constructor(collectionItems = maxAvroCollectionItems) {
    this.collections = new AvroCollectionBudget(collectionItems);
  }

  get size(): number {
    return this.length;
  }

  beginRecord(): number {
    this.collections.items = 0;
    this.recordLimit = this.length + MAX_BLOCK_BYTES;
    return this.length;
  }

  private reserve(count: number): number {
    const start = this.length;
    const end = start + count;
    if (end > this.recordLimit) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'Avro record exceeds the block size limit',
      );
    }
    if (end > this.buffer.length) {
      const capacity = Math.min(
        Math.max(end, this.buffer.length * 2),
        this.recordLimit,
      );
      const expanded = Buffer.allocUnsafe(capacity);
      this.buffer.copy(expanded, 0, 0, start);
      this.buffer = expanded;
    }
    this.length = end;
    return start;
  }

  byte(value: number): void {
    const pos = this.reserve(1);
    this.buffer[pos] = value;
  }

  int(value: number): void {
    let bits = ((value << 1) ^ (value >> 31)) >>> 0;
    while (bits > 127) {
      this.byte((bits & 127) | 128);
      bits >>>= 7;
    }
    this.byte(bits);
  }

  long(value: bigint): void {
    if (value >= -0x8000_0000n && value <= 0x7fff_ffffn) {
      this.int(Number(value));
      return;
    }
    // Outside INT32 the first four groups always have a continuation.
    // Split on a group boundary so both parts are exact JS numbers.
    const bits = (value << 1n) ^ (value >> 63n);
    const low = Number(bits & 0x0fff_ffffn);
    let high = Number(bits >> 28n);
    const pos = this.reserve(4);
    for (let group = 0; group < 4; group++) {
      this.buffer[pos + group] = ((low >>> (7 * group)) & 127) | 128;
    }
    while (high > 127) {
      this.byte((high & 127) | 128);
      // The upper part can still have 36 bits on the first iteration.
      high = Math.floor(high / 128);
    }
    this.byte(high);
  }

  collectionCount(count: number): void {
    this.collections.take(count);
    if (count <= 0x7fff_ffff) {
      this.int(count);
    } else {
      this.long(BigInt(count));
    }
  }

  datum(value: EncodedAvroDatum): void {
    this.collections.take(value.collectionItems);
    this.fixed(value.bytes);
  }

  finishDatum(): EncodedAvroDatum {
    return { bytes: this.finish(), collectionItems: this.collections.items };
  }

  float(value: number): void {
    const pos = this.reserve(4);
    this.buffer.writeFloatLE(value, pos);
  }

  double(value: number): void {
    const pos = this.reserve(8);
    this.buffer.writeDoubleLE(value, pos);
  }

  string(value: string): void {
    const length = Buffer.byteLength(value, 'utf8');
    this.int(length);
    const pos = this.reserve(length);
    this.buffer.write(value, pos, length, 'utf8');
  }

  fixed(value: Buffer): void {
    const pos = this.reserve(value.length);
    value.copy(this.buffer, pos);
  }

  bytes(value: Buffer): void {
    this.int(value.length);
    this.fixed(value);
  }

  finish(): Buffer {
    return this.buffer.subarray(0, this.length);
  }
}

export function readAvroCollection(
  cursor: AvroCursor,
  item: () => void,
): void {
  while (cursor.isValid()) {
    const encodedCount = cursor.collectionBlockCount();
    if (!encodedCount) {
      return;
    }
    const count = cursor.countCollectionItems(
      encodedCount < 0 ? -encodedCount : encodedCount,
    );

    let end: number | undefined;
    if (encodedCount < 0) {
      const size = cursor.readLong();
      if (!cursor.isValid()) {
        return;
      }
      if (!Number.isSafeInteger(size) || size < 0) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Avro collection block size',
        );
      }
      if (size > cursor.buf.length - cursor.pos) {
        cursor.pos = cursor.buf.length + 1;
        return;
      }
      end = cursor.pos + size;
    }

    for (let index = 0; index < count && cursor.isValid(); index++) {
      item();
      if (end !== undefined && cursor.pos > end) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Avro collection block size',
        );
      }
    }
    if (end !== undefined && cursor.pos !== end) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Avro collection block size',
      );
    }
  }
}
