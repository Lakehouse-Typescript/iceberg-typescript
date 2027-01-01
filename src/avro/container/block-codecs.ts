import {
  deflateRawSync,
  crc32,
  inflateRawSync,
  zstdDecompressSync,
} from 'node:zlib';
import { compressZstd, compressionLevel } from '../../compression/index.js';
import { compressSnappy } from '../../compression/snappy-compress.js';
import { IcebergError } from '../../errors.js';
import { isRecord } from '../../metadata/schema/values.js';
import { checkReadLimit } from '../../io/read/limits.js';
import { decompressSnappyBounded } from '../../compression/snappy.js';
import { decompressBzip2, decompressXz }
  from '../../compression/avro-optional-codecs.js';
import { bytesPerMebibyte } from '../../units/bytes.js';
import { isInvalidCompressedData } from '../../compression/native-errors.js';

export const MAX_BLOCK_BYTES = 256 * bytesPerMebibyte;
export type AvroCodec = 'null' | 'deflate' | 'snappy' | 'zstandard';
export type AvroCompression = [codec: AvroCodec, level?: number | undefined];

export function compressBlock(
  codec: AvroCodec,
  raw: Buffer,
  level?: number,
): Buffer {
  switch (codec) {
    case 'null':
      return raw;
    case 'deflate':
      return deflateRawSync(raw, { level });
    case 'zstandard':
      return compressZstd(raw, level);
    case 'snappy': {
      const checksum = Buffer.alloc(4);
      checksum.writeUInt32BE(crc32(raw));
      return Buffer.concat([compressSnappy(raw), checksum]);
    }
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported Avro codec ${codec}`,
      );
  }
}

function decompressAvroBody(
  codec: string,
  data: Buffer,
  limit: number,
): Buffer {
  switch (codec) {
    case 'null':
      checkReadLimit(
        data.length, limit, 'Avro decoded block size', 'bytes',
        'avroDecodedBlockBytes',
      );
      return data;
    case 'bzip2':
      return decompressBzip2(data, limit);
    case 'xz':
      return decompressXz(data, limit);
    case 'deflate':
      return inflateRawSync(data, { maxOutputLength: limit });
    case 'zstandard':
      if (typeof zstdDecompressSync !== 'function') {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          'Zstandard Avro requires Node.js 22.15 or later',
        );
      }
      return zstdDecompressSync(data, { maxOutputLength: limit });
    case 'snappy': {
      if (data.length < 5) {
        throw new IcebergError('CORRUPT_DATA', 'Truncated Snappy block');
      }
      const bytes = Buffer.from(
        decompressSnappyBounded(data.subarray(0, -4), limit),
      );
      if (crc32(bytes) !== data.readUInt32BE(data.length - 4)) {
        throw new IcebergError('CORRUPT_DATA', 'Corrupt Snappy checksum');
      }
      return bytes;
    }
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported Avro codec ${codec}`,
      );
  }
}

export function decompress(codec: string, data: Buffer, limit: number): Buffer {
  try {
    return decompressAvroBody(codec, data, limit);
  } catch (error) {
    if (isRecord(error) && error.code === 'ERR_BUFFER_TOO_LARGE') {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        `Avro decoded block exceeds the ${limit}-byte limit`,
        { cause: error },
      );
    }
    if (isInvalidCompressedData(error)) {
      throw new IcebergError(
        'CORRUPT_DATA', `Invalid Avro ${codec} block`, { cause: error },
      );
    }
    throw error;
  }
}

export function avroWriteCompression(
  properties: Readonly<Record<string, string>>,
  prefix: string,
  defaultCodec?: 'gzip',
): AvroCompression {
  const configured =
    properties[`${prefix}.compression-codec`]?.toLowerCase() ?? defaultCodec;
  const key = `${prefix}.compression-level`;
  switch (configured) {
    case 'uncompressed':
      return ['null'];
    case 'snappy':
      return ['snappy'];
    case 'zstd':
      return [
        'zstandard',
        compressionLevel(key, properties[key], -131072, 22) ?? 1,
      ];
    case 'gzip':
    case undefined:
      return [
        'deflate',
        compressionLevel(key, properties[key], -1, 9) ??
          (configured ? 9 : undefined),
      ];
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported Avro compression codec ${configured}`,
      );
  }
}
