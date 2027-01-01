import { versions } from 'node:process';
import { zstdCompressSync, zstdDecompressSync } from 'node:zlib';
import { decodeLz4Frame, encodeLz4Frame } from '../compression/lz4.js';
import { zstdMagic, ZstdBlockType } from '../compression/zstd-format.js';
import { IcebergError } from '../errors.js';
import { checkReadLimit, type PuffinReadLimitOptions }
  from '../io/read/limits.js';
import type { PuffinCodec } from './index.js';

const emptyZstdFrame = Buffer.from('28b52ffd2000010000', 'hex');

function zstdFrame(input: Buffer): { size: bigint; end: number } {
  let cursor = 0;
  const take = (length: number): Buffer => {
    if (length > input.length - cursor) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Truncated Puffin Zstandard frame',
      );
    }
    const bytes = input.subarray(cursor, cursor + length);
    cursor += length;
    return bytes;
  };
  if (take(4).readUInt32LE() !== zstdMagic) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Puffin Zstandard frame magic',
    );
  }
  const flags = take(1).readUInt8(0);
  if (flags & 0x08) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Puffin Zstandard frame flags',
    );
  }
  const singleSegment = (flags & 0x20) !== 0;
  if (!singleSegment) {
    take(1);
  } // Window descriptor.
  const dictionary = flags & 3;
  take(dictionary === 3 ? 4 : dictionary);
  const contentSize = flags >>> 6;
  const width = contentSize === 0 ? Number(singleSegment) : 1 << contentSize;
  if (width === 0) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Puffin Zstandard frame is missing its content size',
    );
  }
  const bytes = take(width);
  const size =
    width === 8
      ? bytes.readBigUInt64LE()
      : BigInt(bytes.readUIntLE(0, width) + (width === 2 ? 256 : 0));
  for (;;) {
    const header = take(3).readUIntLE(0, 3);
    const type = (header >>> 1) & 3;
    if (type === ZstdBlockType.Reserved) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Puffin Zstandard block');
    }
    take(type === ZstdBlockType.RunLength ? 1 : header >>> 3);
    if (header & 1) {
      break;
    }
  }
  if (flags & 4) {
    take(4);
  }
  return { size, end: cursor };
}

export function compressPuffin(
  bytes: Buffer,
  codec: PuffinCodec | undefined,
): Buffer {
  if (codec === undefined) {
    return bytes;
  }
  if (codec === 'lz4') {
    return encodeLz4Frame(bytes);
  }
  if (codec === 'zstd') {
    const frame = zstdCompressSync(bytes, { pledgedSrcSize: bytes.length });
    const { size, end } = zstdFrame(frame);
    if (size !== BigInt(bytes.length)) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        'Unexpected Puffin Zstandard content size',
      );
    }
    if (end === frame.length) {
      return frame;
    }
    // Deno can emit an extra empty frame after flushing a full output chunk.
    if (versions.deno && frame.subarray(end).equals(emptyZstdFrame)) {
      return frame.subarray(0, end);
    }
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Expected a single Puffin Zstandard frame',
    );
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Unsupported Puffin codec ${codec}`,
  );
}

export function decompressPuffin(
  bytes: Buffer,
  codec: string | undefined,
  limit: number,
  resource: string,
  limitName?: keyof PuffinReadLimitOptions,
): Buffer {
  if (codec === 'lz4') {
    return decodeLz4Frame(bytes, limit, resource, limitName);
  }
  if (codec === 'zstd') {
    const { size, end } = zstdFrame(bytes);
    if (end !== bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Expected a single Puffin Zstandard frame',
      );
    }
    checkReadLimit(size, limit, resource, 'bytes', limitName);
    let decoded: Buffer;
    try {
      decoded = zstdDecompressSync(bytes, {
        maxOutputLength: Math.max(1, Number(size)),
      });
    } catch (cause) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Puffin Zstandard data', {
        cause,
      });
    }
    if (BigInt(decoded.length) !== size) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Puffin Zstandard decoded length',
      );
    }
    return decoded;
  }
  if (codec !== undefined) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported Puffin codec ${codec}`,
    );
  }
  checkReadLimit(bytes.length, limit, resource, 'bytes', limitName);
  return bytes;
}
