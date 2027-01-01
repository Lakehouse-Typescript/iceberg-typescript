import { getIcebergErrorCode, IcebergError } from '../errors.js';
import {
  brotliDecompressSync,
  inflateRawSync,
  zstdDecompressSync,
} from 'node:zlib';
import { lz4BlockInto } from '../compression/lz4.js';
import { lzoBlock } from '../compression/lzo.js';
import { decompressSnappyBounded } from '../compression/snappy.js';
import { decodeUtf8 } from '../values/index.js';
import { isRecord } from '../metadata/schema/values.js';
import { isInvalidCompressedData } from '../compression/native-errors.js';
import { checkReadLimit } from '../io/read/limits.js';
import {
  checkOrcStreamLength, defaultOrcDecodedStreamBytes,
} from './read-limits.js';
import type { OrcStreamFormat, OrcStreamLimits } from './read-limits.js';

export class Bytes {
  private offset = 0;

  constructor(readonly buffer: Buffer) {}

  get remaining(): number {
    return this.buffer.length - this.offset;
  }

  take(length: number): Buffer {
    if (
      !Number.isSafeInteger(length) ||
      length < 0 ||
      length > this.remaining
    ) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated ORC stream');
    }
    const start = this.offset;
    this.offset += length;
    return this.buffer.subarray(start, this.offset);
  }

  byte(): number {
    const byte = this.buffer[this.offset];
    if (byte === undefined) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated ORC stream');
    }
    this.offset++;
    return byte;
  }

  varint(maxBits = 64): bigint {
    let result = 0n;
    for (let shift = 0; shift < maxBits; shift += 7) {
      const byte = this.byte();
      result |= BigInt(byte & 127) << BigInt(shift);
      if (byte < 128) {
        if (result >= 1n << BigInt(maxBits)) {
          throw new IcebergError('CORRUPT_DATA', 'ORC varint overflow');
        }
        return result;
      }
    }
    throw new IcebergError('CORRUPT_DATA', 'ORC varint overflow');
  }

  smallVarint(): number | bigint {
    const start = this.offset;
    let result = 0;
    // Seven bytes fit exactly in a number. Wider encodings retain the 64-bit
    // checks.
    for (let multiplier = 1; multiplier < 2 ** 49; multiplier *= 128) {
      const byte = this.byte();
      result += (byte & 127) * multiplier;
      if (byte < 128) {
        return result;
      }
    }
    this.offset = start;
    return this.varint();
  }

  bigEndian(length: number): bigint {
    let value = 0n;
    for (const byte of this.take(length)) {
      value = (value << 8n) | BigInt(byte);
    }
    return value;
  }
}

export function safeNumber(value: bigint, label: string): number {
  if (value < 0n || value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new IcebergError('CORRUPT_DATA', `Invalid ORC ${label}`);
  }
  return Number(value);
}

export function zigzag(value: bigint): bigint {
  return (value >> 1n) ^ -(value & 1n);
}

type ProtoValue = bigint | Buffer | { fixed64: Buffer };
export class Proto {
  private readonly fields = new Map<number, ProtoValue[]>();

  constructor(buffer: Buffer) {
    const bytes = new Bytes(buffer);
    while (bytes.remaining) {
      const header = safeNumber(bytes.varint(32), 'protobuf key');
      const field = header >>> 3;
      if (!field) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC protobuf field');
      }
      let value: ProtoValue;
      switch (header & 7) {
        case 0:
          value = bytes.varint();
          break;
        case 1:
          value = { fixed64: bytes.take(8) };
          break;
        case 2:
          value = bytes.take(safeNumber(bytes.varint(), 'protobuf size'));
          break;
        case 5:
          bytes.take(4);
          continue;
        default:
          throw new IcebergError(
            'UNSUPPORTED_FEATURE',
            'Unsupported ORC protobuf wire type',
          );
      }
      const previous = this.fields.get(field);
      if (previous) {
        previous.push(value);
      } else {
        this.fields.set(field, [value]);
      }
    }
  }

  has(field: number): boolean {
    return this.fields.has(field);
  }
  uint(field: number, fallback = 0n): bigint {
    const last = this.fields.get(field)?.at(-1);
    if (last === undefined) {
      return fallback;
    }
    if (typeof last !== 'bigint') {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Invalid ORC protobuf integer field ${field}`,
      );
    }
    return last;
  }

  number(field: number, fallback = 0): number {
    return safeNumber(
      this.uint(field, BigInt(fallback)),
      `protobuf field ${field}`,
    );
  }

  double(field: number): number | undefined {
    const last = this.fields.get(field)?.at(-1);
    if (last === undefined) {
      return;
    }
    if (typeof last === 'object' && 'fixed64' in last) {
      return last.fixed64.readDoubleLE();
    }
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid ORC protobuf double field ${field}`,
    );
  }

  fixed64(field: number): Buffer[] {
    return (this.fields.get(field) ?? []).map((value) => {
      if (Buffer.isBuffer(value) && value.length % 8 === 0) {
        return value;
      }
      if (typeof value === 'object' && 'fixed64' in value) {
        return value.fixed64;
      }
      throw new IcebergError(
        'CORRUPT_DATA',
        `Invalid ORC protobuf fixed64 field ${field}`,
      );
    });
  }

  uints(field: number, bits = 32): number[] {
    const out: number[] = [];
    for (const value of this.fields.get(field) ?? []) {
      if (typeof value === 'bigint') {
        out.push(safeNumber(value, 'protobuf list integer'));
      } else if (Buffer.isBuffer(value)) {
        const packed = new Bytes(value);
        while (packed.remaining) {
          out.push(safeNumber(packed.varint(bits), 'packed protobuf integer'));
        }
      } else {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Invalid ORC protobuf packed field ${field}`,
        );
      }
    }
    return out;
  }

  buffers(field: number): Buffer[] {
    return (this.fields.get(field) ?? []).map((item) => {
      if (!Buffer.isBuffer(item)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Invalid ORC protobuf bytes field ${field}`,
        );
      }
      return item;
    });
  }

  texts(field: number): string[] {
    return this.buffers(field).map(decodeUtf8);
  }
  text(field: number): string | undefined {
    return this.texts(field).at(-1);
  }
  messages(field: number): Proto[] {
    return this.buffers(field).map((item) => new Proto(item));
  }
}

export function readOrcStream(
  input: Buffer,
  { codec, blockSize, readLimits }: OrcStreamFormat,
  partial?: boolean,
): Buffer {
  return orcDecompress(input, codec, blockSize, partial, readLimits);
}

export function orcDecompress(
  input: Buffer,
  codec: number,
  blockSize: number,
  partial = false,
  limits?: OrcStreamLimits,
): Buffer {
  checkOrcStreamLength(input.length, codec, limits);
  if (codec === 0) {
    return input;
  }
  const maxDecoded = limits?.decodedBytes ?? defaultOrcDecodedStreamBytes;
  const source = new Bytes(input);
  const chunks: Buffer[] = [];
  let lz4Scratch: Buffer | undefined;
  function decodeBlock(input: Buffer, outputLimit: number): Buffer {
    const settings = { maxOutputLength: outputLimit };
    try {
      switch (codec) {
        case 1: return inflateRawSync(input, settings);
        case 2: return Buffer.from(decompressSnappyBounded(input, outputLimit));
        case 3: return lzoBlock(input, outputLimit);
        case 4: {
          lz4Scratch ??= Buffer.allocUnsafe(outputLimit);
          const length = lz4BlockInto(input, lz4Scratch, outputLimit);
          return Buffer.from(lz4Scratch.subarray(0, length));
        }
        case 5: return zstdDecompressSync(input, settings);
        case 6: return brotliBlock(input, outputLimit);
        default:
          throw new IcebergError(
            'UNSUPPORTED_FEATURE',
            `Unsupported ORC compression codec ${codec}`,
          );
      }
    } catch (cause) {
      const nativeOverflow =
        isRecord(cause) && cause.code === 'ERR_BUFFER_TOO_LARGE';
      if (
        outputLimit === blockSize &&
        (nativeOverflow ||
          (codec !== 5 && getIcebergErrorCode(cause) === 'DATA_SIZE_LIMIT'))
      ) {
        throw oversizedOrcBlock(cause);
      }
      if (nativeOverflow) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT', 'ORC stream exceeds the decoded byte limit',
          { cause },
        );
      }
      if (isInvalidCompressedData(cause)) {
        throw new IcebergError(
          'CORRUPT_DATA', 'Invalid compressed ORC block', { cause },
        );
      }
      throw cause;
    }
  }
  let total = 0;
  while (source.remaining) {
    if (partial && source.remaining < 3) {
      break;
    }
    const header = source.take(3).readUIntLE(0, 3);
    const size = header >>> 1;
    if (!size || size > blockSize) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid ORC compression block size',
      );
    }
    if (partial && source.remaining < size) {
      break;
    }
    const compressed = source.take(size);
    const blockLimit = Math.min(blockSize, maxDecoded - total);
    if (!blockLimit) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'ORC stream exceeds the decoded byte limit',
      );
    }
    if (header & 1) {
      checkReadLimit(
        total + size, maxDecoded, 'ORC decoded stream size', 'bytes',
        'orcDecodedStreamBytes',
      );
      chunks.push(compressed);
      total += size;
      continue;
    }
    const result = decodeBlock(compressed, blockLimit);
    checkReadLimit(
      total + result.length, maxDecoded, 'ORC decoded stream size', 'bytes',
      'orcDecodedStreamBytes',
    );
    chunks.push(result);
    total += result.length;
  }
  const first = chunks[0];
  // Keep raw blocks independent and avoid retaining unused decompression output
  // capacity.
  if (chunks.length === 1 && first) {
    if (first.buffer !== input.buffer &&
      first.buffer.byteLength === first.length) {
      return first;
    }
    const owned = Buffer.allocUnsafeSlow(first.length);
    owned.set(first);
    return owned;
  }
  return Buffer.concat(chunks, total);
}

function brotliBlock(input: Buffer, maxOutputLength: number): Buffer {
  // A decoder can accept a prefix of the block and ignore corrupt bytes.
  // node:zlib's types omit the object returned with info enabled.
  const result: unknown = brotliDecompressSync(input, {
    maxOutputLength, info: true,
  });
  if (Buffer.isBuffer(result)) {
    return result;
  }
  if (isRecord(result) && isRecord(result.engine) &&
      result.engine.bytesWritten === input.length &&
      Buffer.isBuffer(result.buffer)) {
    return result.buffer;
  }
  throw new IcebergError('CORRUPT_DATA', 'Invalid ORC Brotli block');
}

function oversizedOrcBlock(cause: unknown): IcebergError<'CORRUPT_DATA'> {
  return new IcebergError(
    'CORRUPT_DATA',
    'ORC block exceeds its declared compression block size',
    { cause },
  );
}

export function byteRle(input: Buffer, count: number, seek?: number): Buffer {
  const source = new Bytes(input);
  const result = Buffer.allocUnsafe(count);
  let pos = 0;
  let discard = seek ?? 0;
  while (pos < count) {
    const control = source.byte();
    const total = control < 128 ? control + 3 : 256 - control;
    if (seek === undefined && total > count - pos) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'ORC byte run exceeds expected values',
      );
    }
    const skip = Math.min(discard, total);
    const take = Math.min(total - skip, count - pos);
    if (control < 128) {
      result.fill(source.byte(), pos, pos + take);
    } else {
      source.take(total).copy(result, pos, skip, skip + take);
    }
    discard -= skip;
    pos += take;
  }
  if (seek === undefined && source.remaining) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected bytes after ORC byte stream',
    );
  }
  return result;
}

export function bitsRle(
  input: Buffer,
  count: number,
  seek?: number,
  bits = 0,
): boolean[] {
  const bytes = byteRle(input, Math.ceil((count + bits) / 8), seek);
  const result = new Array<boolean>(count);
  for (let i = 0, bit = bits; i < count; i++, bit++) {
    result[i] = (bytes.readUInt8(bit >> 3) & (128 >> (bit & 7))) !== 0;
  }
  return result;
}
