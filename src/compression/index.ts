import { IcebergError } from '../errors.js';
import { constants, zstdCompressSync } from 'node:zlib';

export function compressionLevel(
  key: string,
  value: string | undefined,
  min: number,
  max: number,
): number | undefined {
  if (value === undefined) {
    return;
  }
  const level = Number(value);
  if (
    !/^[+-]?\d+$/.test(value) ||
    !Number.isInteger(level) ||
    level < min ||
    level > max
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid compression level ${key}=${value}; expected ${min} through ${
        max}`,
    );
  }
  return level;
}

export function compressZstd(bytes: Uint8Array, level?: number): Buffer {
  if (typeof zstdCompressSync !== 'function') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Zstandard writing requires Node.js 22.15 or later',
    );
  }
  return zstdCompressSync(
    bytes,
    level === undefined
      ? undefined
      : { params: { [constants.ZSTD_c_compressionLevel]: level } },
  );
}
