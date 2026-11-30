import { gunzipSync } from 'node:zlib';
import { IcebergError, hasErrorCode } from '../errors.js';
import { bytesPerMebibyte } from '../units/bytes.js';

export const maxGzipMetadataBytes = 256 * bytesPerMebibyte;

export function gunzipMetadata(bytes: Uint8Array): Buffer | undefined {
  if (bytes[0] !== 0x1f || bytes[1] !== 0x8b) {
    return;
  }
  try {
    return gunzipSync(bytes, { maxOutputLength: maxGzipMetadataBytes });
  } catch (error) {
    if (hasErrorCode(error, 'ERR_BUFFER_TOO_LARGE')) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        `Decoded gzip metadata exceeds the ${maxGzipMetadataBytes}-byte limit`,
        { cause: error },
      );
    }
    throw error;
  }
}
