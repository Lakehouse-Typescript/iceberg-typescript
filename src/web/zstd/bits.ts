import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';

export function corruptZstd(reason: string): never {
  throw new IcebergError('CORRUPT_DATA', reason);
}

export class ZstdInput {
  private offset = 0;

  constructor(readonly bytes: Uint8Array) {}

  get remaining(): number {
    return this.bytes.length - this.offset;
  }

  peekByte(): number {
    return this.bytes[this.offset] ?? corruptZstd('Truncated Zstandard block');
  }

  take(length: number): Uint8Array {
    if (length > this.remaining) {
      corruptZstd('Truncated Zstandard block');
    }
    const start = this.offset;
    this.offset += length;
    return this.bytes.subarray(start, this.offset);
  }

  read(length: number): number {
    const bytes = this.take(length);
    let value = 0;
    for (let i = length - 1; i >= 0; i--) {
      value = value * 256 + requiredValue(bytes[i], "read bytes byte");
    }
    return value;
  }

  rest(): Uint8Array {
    return this.bytes.subarray(this.offset);
  }
}

function atBits(bytes: Uint8Array, position: number, width: number): number {
  const byte = position >>> 3;
  const shift = position & 7;
  const word = (bytes[byte] ?? 0) |
    ((bytes[byte + 1] ?? 0) << 8) |
    ((bytes[byte + 2] ?? 0) << 16) |
    ((bytes[byte + 3] ?? 0) << 24);
  const low = word >>> shift;
  if (shift + width <= 32) {
    return low & ((1 << width) - 1);
  }
  const high = (bytes[byte + 4] ?? 0) & ((1 << (shift + width - 32)) - 1);
  return low + high * 2 ** (32 - shift);
}

export class ForwardZstdBits {
  private position = 0;

  constructor(private readonly bytes: Uint8Array) {}

  get bytesRead(): number {
    return Math.ceil(this.position / 8);
  }

  peek(width: number): number {
    if (this.position + width > this.bytes.length * 8) {
      corruptZstd('Truncated Zstandard entropy table');
    }
    return atBits(this.bytes, this.position, width);
  }

  read(width: number): number {
    const value = this.peek(width);
    this.position += width;
    return value;
  }
}

export function reverseZstdStart(bytes: Uint8Array): number {
  const end = bytes[bytes.length - 1] ?? 0;
  if (end === 0) {
    corruptZstd('Missing Zstandard bitstream end marker');
  }
  return (bytes.length - 1) * 8 + 31 - Math.clz32(end);
}

export class ReverseZstdBits {
  private position: number;
  private readonly view: DataView;

  constructor(private readonly bytes: Uint8Array) {
    this.position = reverseZstdStart(bytes);
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  get remaining(): number {
    return this.position;
  }

  read(width: number): number {
    if (width === 0) {
      return 0;
    }
    const position = this.position - width;
    if (position < 0) {
      corruptZstd('Truncated Zstandard bitstream');
    }
    this.position = position;
    const byte = position >>> 3;
    const shift = position & 7;
    if (shift + width <= 32 && byte + 4 <= this.view.byteLength) {
      return (this.view.getUint32(byte, true) >>> shift) & ((1 << width) - 1);
    }
    return atBits(this.bytes, position, width);
  }

  finish(): void {
    if (this.position !== 0) {
      corruptZstd('Unconsumed bits in Zstandard bitstream');
    }
  }
}
