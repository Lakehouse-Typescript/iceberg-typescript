import { IcebergError } from '../../../errors.js';
export class ParquetReadCursor {
  offset = 0;
  readonly bytes: Uint8Array;
  private readonly view: DataView;

  constructor(bytes: Uint8Array) {
    this.bytes = Buffer.isBuffer(bytes)
      ? new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength)
      : bytes;
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  get remaining(): number {
    return this.bytes.length - this.offset;
  }

  skip(length: number): number {
    if (
      !Number.isSafeInteger(length) ||
      length < 0 ||
      length > this.remaining
    ) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet value length');
    }
    const start = this.offset;
    this.offset += length;
    return start;
  }

  take(length: number): Uint8Array {
    const start = this.skip(length);
    return this.bytes.subarray(start, this.offset);
  }

  byte(): number {
    if (this.remaining < 1) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated Parquet value');
    }
    return this.view.getUint8(this.offset++);
  }

  uint32(): number {
    if (this.remaining < 4) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated Parquet value');
    }
    const value = this.view.getUint32(this.offset, true);
    this.offset += 4;
    return value;
  }

  unsigned(): number {
    let value = 0;
    for (let shift = 0; shift < 32; shift += 7) {
      const byte = this.byte();
      if (shift === 28 && byte > 15) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Parquet varint exceeds 32 bits',
        );
      }
      value |= (byte & 127) << shift;
      if (byte < 128) {
        return value >>> 0;
      }
    }
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet varint');
  }

  signed(): number {
    const value = this.unsigned();
    return (value >>> 1) ^ -(value & 1);
  }

  long(): bigint {
    let value = 0n;
    for (let shift = 0n; shift < 64n; shift += 7n) {
      const byte = this.byte();
      if (shift === 63n && byte > 1) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Parquet varint exceeds 64 bits',
        );
      }
      value |= BigInt(byte & 127) << shift;
      if (byte < 128) {
        return (value >> 1n) ^ -(value & 1n);
      }
    }
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet varint');
  }
}
