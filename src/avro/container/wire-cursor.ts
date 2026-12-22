import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import { bytesPerKibibyte } from '../../units/bytes.js';
import { TruncatedAvroRecord } from '../../error-definitions.js';
import { decodeAvroText } from '../text.js';
export { TruncatedAvroRecord } from '../../error-definitions.js';

export interface AvroCachedText {
  /** Triples of wire start, wire end, and end in the joined string. */
  readonly offsets: Uint16Array | Uint32Array;
  readonly text: string;
  readonly bytes: number;
}

export class RootTextCapture {
  private readonly offsets: Uint16Array | Uint32Array;
  private readonly parts: string[] = [];
  private textLength = 0;
  private overflow = false;
  private readonly textLimit: number;

  constructor(capacity: number, payloadLength: number) {
    const OffsetArray = payloadLength <= 0xffff ? Uint16Array : Uint32Array;
    this.offsets = new OffsetArray(capacity * 3);
    this.textLimit = Math.min(payloadLength, 256 * bytesPerKibibyte);
  }

  add(start: number, end: number, value: string): void {
    if (this.overflow) {
      return;
    }
    const slot = this.parts.length * 3;
    this.textLength += value.length;
    if (this.textLength > this.textLimit || slot === this.offsets.length) {
      this.overflow = true;
      this.parts.length = 0;
      return;
    }
    this.parts.push(value);
    this.offsets[slot] = start;
    this.offsets[slot + 1] = end;
    this.offsets[slot + 2] = this.textLength;
  }

  finish(): AvroCachedText | undefined {
    if (this.overflow || !this.parts.length) {
      return;
    }
    return {
      offsets: this.offsets.subarray(0, this.parts.length * 3),
      text: this.parts.join(''),
      bytes: this.offsets.byteLength + this.textLength * 2 + 128,
    };
  }
}

export function decodeAvroBoolean(value: number): boolean {
  if (value !== 0 && value !== 1) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Avro boolean');
  }
  return value === 1;
}

const oneByteLongs = Array.from(
  { length: 128 }, (_, value) => BigInt((value >>> 1) ^ -(value & 1)),
);

export class WireCursor {
  private textIndex = 0;
  textCapture: RootTextCapture | undefined;

  constructor(
    private readonly bytes: Buffer,
    private readonly cachedText?: AvroCachedText,
    public pos = 0,
  ) {}

  get offset(): number {
    return this.pos;
  }

  set offset(value: number) {
    this.pos = value;
  }

  byte(): number {
    const value = this.bytes[this.pos++];
    if (value === undefined) {
      throw new TruncatedAvroRecord();
    }
    return value;
  }

  int(): number {
    const bytes = this.bytes;
    const start = this.pos;
    const first = bytes[start];
    if (first === undefined) {
      throw new TruncatedAvroRecord();
    }
    if (first < 128) {
      this.pos = start + 1;
      return (first >>> 1) ^ -(first & 1);
    }
    const second = bytes[start + 1];
    if (second === undefined) {
      throw new TruncatedAvroRecord();
    }
    const low = (first & 127) | ((second & 127) << 7);
    if (second < 128) {
      this.pos = start + 2;
      return (low >>> 1) ^ -(low & 1);
    }
    const third = bytes[start + 2];
    if (third === undefined) {
      throw new TruncatedAvroRecord();
    }
    if (third < 128) {
      this.pos = start + 3;
      return ((low | (third << 14)) >>> 1) ^ -(low & 1);
    }
    return this.wideInt();
  }

  private wideInt(): number {
    let next = this.byte();
    let value = next & 127;
    for (let shift = 7; next & 128; shift += 7) {
      next = this.byte();
      if (shift === 28 && next > 15) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Avro int');
      }
      value |= (next & 127) << shift;
    }
    return (value >>> 1) ^ -(value & 1);
  }

  long(repeated?: Map<number, bigint>): bigint {
    const first = this.byte();
    if (first < 128) {
      return requiredValue(
        oneByteLongs[first],
        'single-byte Avro zig-zag lookup',
      );
    }
    const second = this.byte();
    const low = (first & 127) | ((second & 127) << 7);
    const value = second < 128
      ? (low >>> 1) ^ -(low & 1) : this.readLongTail(low);
    if (typeof value === 'bigint') {
      return value;
    }
    if (!repeated) {
      return BigInt(value);
    }
    const previous = repeated.get(value);
    if (previous !== undefined) {
      return previous;
    }
    const exact = BigInt(value);
    if (repeated.size < 64) {
      repeated.set(value, exact);
    }
    return exact;
  }

  private readLongTail(low: number): number | bigint {
    let scale = 1 << 14;
    for (let index = 2; index < 7; index++, scale *= 128) {
      const byte = this.byte();
      low += (byte & 127) * scale;
      if (byte < 128) {
        return low % 2 ? -(low + 1) / 2 : low / 2;
      }
    }
    let high = 0;
    for (let shift = 0; shift <= 14; shift += 7) {
      const byte = this.byte();
      if (shift === 14 && byte > 1) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Avro long');
      }
      high |= (byte & 127) << shift;
      if (byte < 128) {
        const magnitude = (BigInt(high) << 48n) | BigInt(Math.floor(low / 2));
        return low % 2 ? -magnitude - 1n : magnitude;
      }
    }
    throw new IcebergError('CORRUPT_DATA', 'Invalid Avro long');
  }

  skipLong(): void {
    for (let index = 0; index < 10; index++) {
      const byte = this.byte();
      if (index === 9 && byte > 1) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Avro long');
      }
      if (byte < 128) {
        return;
      }
    }
  }

  skip(length: number): number {
    const start = this.pos;
    if (length < 0 || length > this.bytes.length - start) {
      throw new TruncatedAvroRecord();
    }
    this.pos += length;
    return start;
  }

  text(): string {
    const length = this.int();
    const start = this.skip(length);
    return decodeAvroText(this.bytes.subarray(start, start + length));
  }

  rootText(): string {
    const start = this.pos;
    const cached = this.cachedText;
    if (cached) {
      const { offsets, text } = cached;
      let index = this.textIndex;
      // Different projections can skip text fields or read fields absent from
      // the cache.
      while ((offsets[index] ?? Infinity) < start) {
        index += 3;
      }
      this.textIndex = index;
      const end = offsets[index + 1];
      const textStart = index === 0 ? 0 : offsets[index - 1];
      const textEnd = offsets[index + 2];
      if (
        offsets[index] === start &&
        end !== undefined &&
        textStart !== undefined &&
        textEnd !== undefined
      ) {
        this.textIndex += 3;
        this.pos = end;
        return text.slice(textStart, textEnd);
      }
    }
    const value = this.text();
    this.textCapture?.add(start, this.pos, value);
    return value;
  }

  binary(length: number): Buffer {
    const start = this.skip(length);
    const value = Buffer.allocUnsafe(length);
    if (length <= 8) {
      for (let i = 0; i < length; i++) {
        value[i] = this.bytes.readUInt8(start + i);
      }
    } else {
      this.bytes.copy(value, 0, start, start + length);
    }
    return value;
  }

  float(): number {
    return this.bytes.readFloatLE(this.skip(4));
  }
  double(): number {
    return this.bytes.readDoubleLE(this.skip(8));
  }

  finish(): void {
    if (this.pos !== this.bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Unexpected data after Avro records',
      );
    }
  }
}

export type Decoder = (source: WireCursor) => unknown;
export const readInt: Decoder = (source) => source.int();
