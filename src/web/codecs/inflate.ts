import { IcebergError } from '../../errors.js';
import { Inflate } from 'pako';
import { bytesPerKibibyte, bytesPerMebibyte } from '../../units/bytes.js';

export const maxDefaultBytes = 256 * bytesPerMebibyte;

function inflate(
  bytes: Uint8Array,
  windowBits: number,
  options?: { maxOutputLength?: number },
): Buffer {
  const limit = options?.maxOutputLength ?? maxDefaultBytes;
  const chunkSize = options?.maxOutputLength === undefined
    ? 64 * bytesPerKibibyte
    : Math.min(256 * bytesPerKibibyte, Math.max(1, limit + 1));
  const decoder = new Inflate({ windowBits, chunkSize });
  const chunks: Uint8Array[] = [];
  let output = 0;
  decoder.onData = (chunk) => {
    output += chunk.length;
    if (output > limit) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'Decompressed data exceeds its size limit',
      );
    }
    chunks.push(chunk);
  };
  if (!decoder.push(bytes, true) || decoder.err || !decoder.ended) {
    throw new IcebergError(
      'CORRUPT_DATA',
      decoder.msg || 'Invalid compressed data',
    );
  }
  const [chunk] = chunks;
  return chunks.length === 1 && chunk
    ? Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
    : Buffer.concat(chunks, output);
}

export const inflateRawSync = (
  bytes: Uint8Array,
  options?: { maxOutputLength?: number },
) => inflate(bytes, -15, options);
export const gunzipSync = (
  bytes: Uint8Array,
  options?: { maxOutputLength?: number },
) => inflate(bytes, 31, options);
