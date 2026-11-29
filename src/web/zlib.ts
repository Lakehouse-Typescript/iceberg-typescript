import { IcebergError } from '../errors.js';
import { decompress as brotliDecompress } from 'brotli/decompress';
import { deflateRaw, gzip } from 'pako';
import { maxDefaultBytes } from './inflate.js';
import { compressZstd } from './zstd-compress.js';
import { decompressZstd } from './zstd.js';

export { gunzipSync, inflateRawSync } from './inflate.js';

export const constants = {
  Z_BEST_SPEED: 1,
  Z_DEFAULT_COMPRESSION: -1,
  BROTLI_PARAM_QUALITY: 1,
  ZSTD_c_compressionLevel: 100,
};
interface CodecOptions {
  level?: number;
  maxOutputLength?: number;
  params?: Record<number, number>;
}

const crcTable = Uint32Array.from({ length: 256 }, (_, index) => {
  let sum = index;
  for (let bit = 0; bit < 8; bit++) {
    sum = (sum >>> 1) ^ (sum & 1 ? 0xedb8_8320 : 0);
  }
  return sum;
});
let crcSlices: Uint32Array | undefined;

function makeCrcSlices(): Uint32Array {
  const table = new Uint32Array(2048);
  table.set(crcTable);
  for (let index = 256; index < table.length; index++) {
    const sum = table[index - 256] ?? 0;
    table[index] = (sum >>> 8) ^ (crcTable[sum & 255] ?? 0);
  }
  return table;
}

export function crc32(bytes: Uint8Array, seed = 0): number {
  let sum = seed ^ -1;
  let index = 0;
  if (bytes.length >= 64) {
    const table = (crcSlices ??= makeCrcSlices());
    const words = new DataView(
      bytes.buffer, bytes.byteOffset, bytes.byteLength,
    );
    // Each lookup advances its byte through the rest of the block.
    for (; index + 8 <= bytes.length; index += 8) {
      const first = sum ^ words.getUint32(index, true);
      const second = words.getUint32(index + 4, true);
      sum =
        (table[1792 + (first & 255)] ?? 0) ^
        (table[1536 + ((first >>> 8) & 255)] ?? 0) ^
        (table[1280 + ((first >>> 16) & 255)] ?? 0) ^
        (table[1024 + (first >>> 24)] ?? 0) ^
        (table[768 + (second & 255)] ?? 0) ^
        (table[512 + ((second >>> 8) & 255)] ?? 0) ^
        (table[256 + ((second >>> 16) & 255)] ?? 0) ^
        (table[second >>> 24] ?? 0);
    }
  }
  for (; index < bytes.length; index++) {
    const byte = bytes[index] ?? 0;
    sum = (sum >>> 8) ^ (crcTable[(sum ^ byte) & 255] ?? 0);
  }
  return (sum ^ -1) >>> 0;
}

export function deflateRawSync(
  bytes: Uint8Array,
  options?: CodecOptions,
): Buffer {
  const level = options?.level;
  return Buffer.from(
    deflateRaw(bytes, level === undefined ? undefined : { level }),
  );
}

export function gzipSync(bytes: Uint8Array, options?: CodecOptions): Buffer {
  const level = options?.level;
  const frame = gzip(bytes, level === undefined ? undefined : { level });
  return Buffer.from(frame.buffer, frame.byteOffset, frame.byteLength);
}

export function zstdCompressSync(
  bytes: Uint8Array,
  options?: CodecOptions,
): Buffer {
  const level = options?.params?.[constants.ZSTD_c_compressionLevel];
  const frame = compressZstd(bytes, level);
  return Buffer.from(frame.buffer, frame.byteOffset, frame.byteLength);
}

export function zstdDecompressSync(
  bytes: Uint8Array,
  options?: CodecOptions,
): Buffer {
  return decompressZstd(bytes, options?.maxOutputLength ?? maxDefaultBytes);
}

export function brotliDecompressSync(
  bytes: Uint8Array,
  options: CodecOptions,
): Buffer {
  return Buffer.from(
    brotliDecompress(bytes, options.maxOutputLength ?? maxDefaultBytes),
  );
}

export function brotliCompressSync(): never {
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    'Brotli Parquet writing is unavailable in web runtimes',
  );
}
