import { checkOrcWriteBytes } from './limits.js';
import { IcebergError } from '../../errors.js';
import { constants, deflateRawSync, zstdCompressSync } from 'node:zlib';
import { encodeLz4Block } from '../../compression/lz4.js';
import { compressSnappy } from '../../compression/snappy-compress.js';
import { defaultOrcCompressionBlockBytes } from '../constants.js';

function putVarint(bytes: number[], value: bigint): void {
  while (value >= 128n) {
    bytes.push(Number(value & 127n) | 128);
    value >>= 7n;
  }
  bytes.push(Number(value));
}

function signedVarint(value: bigint): bigint {
  return value < 0n ? -2n * value - 1n : 2n * value;
}

function varints(values: Iterable<bigint, unknown, unknown>): Buffer {
  const bytes: number[] = [];
  for (const value of values) {
    putVarint(bytes, value);
  }
  return Buffer.from(bytes);
}

export class OrcProtoWriter {
  private readonly parts: Uint8Array[] = [];

  uint(field: number, value: number | bigint): this {
    this.parts.push(varints([BigInt(field << 3), BigInt(value)]));
    return this;
  }

  sint(field: number, value: bigint): this {
    return this.uint(field, signedVarint(value));
  }

  bytes(field: number, data: Uint8Array): this {
    this.parts.push(
      varints([BigInt((field << 3) | 2), BigInt(data.length)]),
      data,
    );
    return this;
  }

  text(field: number, value: string): this {
    return this.bytes(field, Buffer.from(value));
  }

  message(field: number, value: OrcProtoWriter, maxBytes?: number): this {
    return this.bytes(field, value.finish(maxBytes));
  }

  packed(field: number, values: readonly number[]): this {
    if (values.length) {
      this.bytes(field, varints(values.map(BigInt)));
    }
    return this;
  }

  finish(maxBytes?: number): Buffer {
    if (maxBytes === undefined) {
      return Buffer.concat(this.parts);
    }
    const bytes = this.parts.reduce((size, part) => size + part.length, 0);
    checkOrcWriteBytes(bytes, maxBytes, 'ORC metadata section');
    return Buffer.concat(this.parts, bytes);
  }
}

export function orcSignedVarints(values: readonly bigint[]): Buffer {
  return varints(values.map(signedVarint));
}

export function orcWriteIntegers(
  values: readonly bigint[],
  signed: boolean,
): Buffer {
  const bytes: number[] = [];
  for (let start = 0; start < values.length; start += 128) {
    const count = Math.min(128, values.length - start);
    bytes.push(256 - count);
    for (const value of values.slice(start, start + count)) {
      putVarint(bytes, signed ? signedVarint(value) : value);
    }
  }
  return Buffer.from(bytes);
}

export function orcWriteBits(values: readonly boolean[]): Buffer {
  const packed = Buffer.alloc(Math.ceil(values.length / 8));
  for (const [index, value] of values.entries()) {
    if (value) {
      const position = index >> 3;
      packed.writeUInt8(
        packed.readUInt8(position) | (128 >> (index & 7)),
        position,
      );
    }
  }
  return orcBitLiteralRuns(packed);
}

export function orcNullPresence(valueCount: number): Buffer {
  return orcBitLiteralRuns(Buffer.alloc(Math.ceil(valueCount / 8)));
}

function orcBitLiteralRuns(packed: Buffer): Buffer {
  const out = Buffer.allocUnsafe(
    packed.length + Math.ceil(packed.length / 128),
  );
  let offset = 0;
  for (let start = 0; start < packed.length; start += 128) {
    const count = Math.min(128, packed.length - start);
    out.writeUInt8(256 - count, offset++);
    offset += packed.copy(out, offset, start, start + count);
  }
  return out;
}

export function orcWriteCompression(
  properties: Readonly<Record<string, string>>,
) {
  const codec = (
    properties['write.orc.compression-codec'] ?? 'zlib'
  ).toLowerCase();
  const strategy = (
    properties['write.orc.compression-strategy'] ?? 'speed'
  ).toLowerCase();
  if (strategy !== 'speed' && strategy !== 'compression') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported ORC compression strategy ${strategy}`,
    );
  }
  const blockSize = defaultOrcCompressionBlockBytes;
  let kind: number;
  let compress: (chunk: Buffer) => Uint8Array;
  switch (codec) {
    case 'none':
      return { kind: 0, blockSize, encode: (data: Buffer) => data };
    case 'zlib':
      kind = 1;
      compress = (chunk) =>
        deflateRawSync(chunk, {
          level:
            strategy === 'speed'
              ? constants.Z_BEST_SPEED
              : constants.Z_DEFAULT_COMPRESSION,
        });
      break;
    case 'snappy':
      kind = 2;
      compress = compressSnappy;
      break;
    case 'lz4':
      kind = 4;
      compress = encodeLz4Block;
      break;
    case 'zstd':
      kind = 5;
      compress = (chunk) => zstdCompressSync(chunk);
      break;
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported ORC write compression ${codec}`,
      );
  }
  return {
    kind,
    blockSize,
    encode(data: Buffer): Buffer {
      const parts: Uint8Array[] = [];
      for (let start = 0; start < data.length; start += blockSize) {
        const chunk = data.subarray(start, start + blockSize);
        const compressed = compress(chunk);
        const original = compressed.length >= chunk.length;
        const body = original ? chunk : compressed;
        const header = Buffer.allocUnsafe(3);
        header.writeUIntLE((body.length << 1) | Number(original), 0, 3);
        parts.push(header, body);
      }
      return Buffer.concat(parts);
    },
  };
}
