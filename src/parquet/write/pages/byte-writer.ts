import { withIcebergErrorCode } from '../../../errors.js';
import { bytesPerKibibyte } from '../../../units/bytes.js';

const defaultByteWriterCapacity = bytesPerKibibyte;

export class ByteWriter {
  private bytes: Uint8Array<ArrayBuffer>;
  view: DataView<ArrayBuffer>;
  offset = 0;
  private written = 0;

  constructor(capacity = defaultByteWriterCapacity, maxCapacity?: number) {
    const canResize = maxCapacity &&
      typeof ArrayBuffer.prototype.resize === 'function';
    this.bytes = canResize
      ? new Uint8Array(new ArrayBuffer(capacity, {
        maxByteLength: maxCapacity,
      }))
      : new Uint8Array(capacity);
    this.view = new DataView(this.bytes.buffer);
  }

  get buffer(): ArrayBuffer {
    return this.bytes.buffer;
  }
  get position(): number {
    return this.written + this.offset;
  }

  /**
   * Releases this segment without changing the file offsets of subsequent
   * writes.
   */
  drain(): Uint8Array {
    const bytes = this.getBytes();
    this.written += this.offset;
    this.offset = 0;
    this.bytes = new Uint8Array(defaultByteWriterCapacity);
    this.view = new DataView(this.bytes.buffer);
    return bytes;
  }

  ensure(size: number): void {
    const needed = this.offset + size;
    if (needed <= this.bytes.length) {
      return;
    }
    const capacity = Math.max(needed, this.bytes.length * 2);
    const { buffer } = this.bytes;
    if (buffer.resizable && needed <= buffer.maxByteLength) {
      buffer.resize(Math.min(capacity, buffer.maxByteLength));
      return;
    }
    const replacement = new Uint8Array(capacity);
    replacement.set(this.bytes.subarray(0, this.offset));
    this.bytes = replacement;
    this.view = new DataView(replacement.buffer);
  }

  takeBuffer(): ArrayBuffer {
    const { buffer, offset } = this;
    return buffer.transferToFixedLength?.(offset) ?? buffer.slice(0, offset);
  }

  getBytes(): Uint8Array<ArrayBuffer> {
    return this.bytes.subarray(0, this.offset);
  }

  appendUint8(value: number): void {
    this.ensure(1);
    this.bytes[this.offset++] = value;
  }

  appendUint32(value: number): void {
    this.ensure(4);
    this.view.setUint32(this.offset, value, true);
    this.offset += 4;
  }

  appendFloat64(value: number): void {
    this.ensure(8);
    this.view.setFloat64(this.offset, value, true);
    this.offset += 8;
  }

  appendBytes(bytes: Uint8Array): void {
    this.ensure(bytes.length);
    this.bytes.set(bytes, this.offset);
    this.offset += bytes.length;
  }

  appendUtf8WithLength(value: string): void {
    const { length } = value;
    if (length < 128) {
      this.ensure(length + 1);
      const start = this.offset + 1;
      let index = 0;
      while (index < length) {
        const code = value.charCodeAt(index);
        if (code > 127) {
          break;
        }
        this.bytes[start + index] = code;
        index++;
      }
      if (index === length) {
        this.bytes[this.offset] = length;
        this.offset = start + length;
        return;
      }
    }
    const bytes = Buffer.from(value);
    this.appendVarInt(bytes.length);
    this.appendBytes(bytes);
  }

  appendVarInt(value: number): void {
    this.ensure(value >>> 0 < 128 ? 1 : 5);
    this.writeVarInt(value);
  }

  appendCompactIntField(value: number): void {
    const wire = ((value << 1) ^ (value >> 31)) >>> 0;
    this.ensure(wire < 128 ? 2 : 6);
    this.bytes[this.offset++] = 0x15; // Compact i32, field delta one.
    this.writeVarInt(wire);
  }

  private writeVarInt(value: number): void {
    while (value >>> 0 >= 128) {
      this.bytes[this.offset++] = (value & 127) | 128;
      value >>>= 7;
    }
    this.bytes[this.offset++] = value;
  }

  appendVarBigInt(value: bigint): void {
    if (value >= 0n && value <= 0xffff_ffffn) {
      this.appendVarInt(Number(value));
      return;
    }
    if (value < 0n || value > 0xffff_ffff_ffff_ffffn) {
      throw withIcebergErrorCode(
        new RangeError('Parquet varint exceeds 64 bits'),
        'INVALID_ARGUMENT',
      );
    }
    this.ensure(10);
    while (value >= 128n) {
      this.bytes[this.offset++] = Number(value & 127n) | 128;
      value >>= 7n;
    }
    this.bytes[this.offset++] = Number(value);
  }

  appendZigZag(value: number | bigint): void {
    const number = Number(value);
    if (typeof value === 'number' || (number | 0) === number) {
      this.appendVarInt((number << 1) ^ (number >> 31));
    } else {
      this.appendVarBigInt((value << 1n) ^ (value >> 63n));
    }
  }
}
