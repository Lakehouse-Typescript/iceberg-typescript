import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import { decompress as brotliDecompress } from 'brotli/decompress';
import { deflateRaw, gzip } from 'pako';
import { maxDefaultBytes } from './inflate.js';
import { compressZstd } from '../zstd/compress.js';
import { decompressZstd } from '../zstd/index.js';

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
    const sum = requiredValue(
      table[index - 256],
      "makeCrcSlices table element",
    );
    table[index] = (sum >>> 8) ^ requiredValue(
      crcTable[sum & 255],
      "makeCrcSlices crcTable element",
    );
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
        requiredValue(table[1792 + (first & 255)], "crc32 table element") ^
        requiredValue(
          table[1536 + ((first >>> 8) & 255)],
          "crc32 table element",
        ) ^
        requiredValue(
          table[1280 + ((first >>> 16) & 255)],
          "crc32 table element",
        ) ^
        requiredValue(table[1024 + (first >>> 24)], "crc32 table element") ^
        requiredValue(table[768 + (second & 255)], "crc32 table element") ^
        requiredValue(
          table[512 + ((second >>> 8) & 255)],
          "crc32 table element",
        ) ^
        requiredValue(
          table[256 + ((second >>> 16) & 255)],
          "crc32 table element",
        ) ^
        requiredValue(table[second >>> 24], "crc32 table element");
    }
  }
  for (; index < bytes.length; index++) {
    const byte = requiredValue(bytes[index], "crc32 bytes byte");
    sum = (sum >>> 8) ^ requiredValue(
      crcTable[(sum ^ byte) & 255],
      "crc32 crcTable element",
    );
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
