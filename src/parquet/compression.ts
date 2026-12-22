import { IcebergError } from '../errors.js';
import { brotliCompressSync, constants, gzipSync } from 'node:zlib';
import type { CompressionCodec } from './types.js';
import type { Compressors } from './write/types.js';
import {
  parquetColumnCodecPrefix,
  parquetColumnLevelPrefix,
  parquetDeleteColumnCodecPrefix,
  parquetDeleteColumnLevelPrefix,
} from '../metadata/schema/column-properties.js';
import { compressZstd, compressionLevel } from '../compression/index.js';
import { encodeHadoopLz4, encodeLz4Block } from '../compression/lz4.js';

interface ParquetWriteCompression {
  codec: CompressionCodec;
  compressors?: Compressors;
}

export type ParquetColumnCompression = (
  name: string,
) => ParquetWriteCompression | undefined;

const defaultBrotliQuality = 4;

function parquetCompression(
  codecValue: string,
  level?: string,
  levelKey = 'write.parquet.compression-level',
): ParquetWriteCompression {
  const codec = codecValue.toUpperCase();
  switch (codec) {
    case 'UNCOMPRESSED':
    case 'SNAPPY':
      return { codec };
    case 'GZIP': {
      const quality = compressionLevel(levelKey, level, -1, 9);
      return {
        codec,
        compressors: { GZIP: (bytes) => gzipSync(bytes, { level: quality }) },
      };
    }
    case 'BROTLI': {
      const quality = compressionLevel(levelKey, level, 0, 11) ??
        defaultBrotliQuality;
      const settings = {
        params: { [constants.BROTLI_PARAM_QUALITY]: quality },
      };
      return {
        codec,
        compressors: { BROTLI: (bytes) => brotliCompressSync(bytes, settings) },
      };
    }
    case 'ZSTD': {
      const quality = compressionLevel(levelKey, level, -131072, 22);
      return {
        codec,
        compressors: { ZSTD: (bytes) => compressZstd(bytes, quality) },
      };
    }
    case 'LZ4':
      return { codec, compressors: { LZ4: encodeHadoopLz4 } };
    case 'LZ4_RAW':
      return { codec, compressors: { LZ4_RAW: encodeLz4Block } };
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported Parquet compression codec ${codecValue}`,
      );
  }
}

export function parquetWriteCompression(
  properties: Readonly<Record<string, string>>,
  deleteFile: boolean,
): { file: ParquetWriteCompression; forColumn?: ParquetColumnCompression } {
  const data = 'write.parquet';
  const deletes = 'write.delete.parquet';
  const codecKey =
    deleteFile && properties[`${deletes}.compression-codec`] !== undefined
      ? `${deletes}.compression-codec`
      : `${data}.compression-codec`;
  const levelKey =
    deleteFile && properties[`${deletes}.compression-level`] !== undefined
      ? `${deletes}.compression-level`
      : `${data}.compression-level`;
  const file = parquetCompression(
    properties[codecKey] ?? 'snappy',
    properties[levelKey],
    levelKey,
  );
  const prefixes = [parquetColumnCodecPrefix, parquetColumnLevelPrefix];
  if (deleteFile) {
    prefixes.push(
      parquetDeleteColumnCodecPrefix,
      parquetDeleteColumnLevelPrefix,
    );
  }
  if (
    !Object.keys(properties).some((key) =>
      prefixes.some((prefix) => key.startsWith(prefix)),
    )
  ) {
    return { file };
  }

  const columnKey = (
    name: string,
    dataPrefix: string,
    deletePrefix: string,
  ): string | undefined => {
    if (deleteFile && properties[deletePrefix + name] !== undefined) {
      return deletePrefix + name;
    }
    if (properties[dataPrefix + name] !== undefined) {
      return dataPrefix + name;
    }
  };
  return {
    file,
    forColumn(name) {
      const codecOverride = columnKey(
        name,
        parquetColumnCodecPrefix,
        parquetDeleteColumnCodecPrefix,
      );
      const levelOverride = columnKey(
        name,
        parquetColumnLevelPrefix,
        parquetDeleteColumnLevelPrefix,
      );
      if (codecOverride === undefined && levelOverride === undefined) {
        return;
      }
      const codec =
        codecOverride === undefined ? file.codec : properties[codecOverride];
      if (codec === undefined) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing Parquet compression codec for ${name}`,
        );
      }
      const columnLevelKey =
        levelOverride ??
        (codec.toUpperCase() === file.codec ? levelKey : undefined);
      return parquetCompression(
        codec,
        columnLevelKey === undefined ? undefined : properties[columnLevelKey],
        columnLevelKey,
      );
    },
  };
}
