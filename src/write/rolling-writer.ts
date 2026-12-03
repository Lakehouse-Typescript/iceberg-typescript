import {
  WRITE_TARGET_FILE_SIZE, DELETE_TARGET_FILE_SIZE,
} from '../table/properties.js';
import { encodeTableAvro } from '../avro/table/writer.js';
import { sealFile } from '../encryption/index.js';
import type { EncryptionWriter } from '../encryption/index.js';
import { positiveLongProperty } from '../metadata/schema/values.js';
import type { Schema } from '../metadata/index.js';
import type { WriteFormat } from './index.js';
import { OrcFileTailLimitError } from '../orc/write/limits.js';
import { bytesPerMebibyte } from '../units/bytes.js';

export function targetFileSize(
  properties: Readonly<Record<string, string>> | undefined,
  deleteFile = false,
): bigint {
  const key = deleteFile
    ? DELETE_TARGET_FILE_SIZE
    : WRITE_TARGET_FILE_SIZE;
  const value = properties?.[key];
  if (value === undefined) {
    return BigInt((deleteFile ? 64 : 512) * bytesPerMebibyte);
  }
  return positiveLongProperty(value, key);
}

export async function* encodeRolledFiles<Row>(
  schema: Schema,
  rows: Row[],
  format: WriteFormat,
  properties: Readonly<Record<string, string>> | undefined,
  target: bigint,
  encryption?: EncryptionWriter,
  deleteFile = false,
) {
  if (format === 'parquet') {
    const { encodeRolledParquetFiles } =
      await import('../parquet/write/rolling.js');
    yield* encodeRolledParquetFiles(
      schema,
      rows,
      properties,
      target,
      encryption,
      deleteFile,
    );
    return;
  }
  const orc =
    format === 'orc' ? await import('../orc/write/index.js') : undefined;
  const upperBounds = rows.length ? [rows.length] : [];
  let start = 0;
  for (
    let end = upperBounds.pop();
    end !== undefined;
    end = upperBounds.pop()
  ) {
    const batch =
      start === 0 && end === rows.length ? rows : rows.slice(start, end);
    let encoded: {
      bytes: Uint8Array;
      keyMetadata?: Uint8Array | null;
      splitOffsets: bigint[] | null;
      columnSizes: Map<number, bigint> | null;
    };
    try {
      encoded = orc
        ? orc.encodeOrc(schema, batch, properties, encryption)
        : {
            ...sealFile(
              encodeTableAvro(schema, batch, properties, deleteFile),
              encryption,
            ),
            splitOffsets: null,
            columnSizes: null,
          };
    } catch (error) {
      if (!(error instanceof OrcFileTailLimitError) || batch.length === 1) {
        throw error;
      }
      upperBounds.push(end, start + Math.floor(batch.length / 2));
      continue;
    }
    if (BigInt(encoded.bytes.length) > target && batch.length > 1) {
      const estimated = Math.floor(
        batch.length * (Number(target) / encoded.bytes.length),
      );
      // Bound the split so skewed batches cannot repeatedly re-encode almost
      // all their rows.
      const count = Math.max(
        Math.floor(batch.length / 2),
        Math.min(batch.length - Math.ceil(batch.length / 4), estimated),
      );
      upperBounds.push(end, start + count);
      continue;
    }
    start = end;
    yield {
      rows: batch,
      bytes: encoded.bytes,
      keyMetadata: encoded.keyMetadata ?? null,
      splitOffsets: encoded.splitOffsets,
      columnSizes: encoded.columnSizes,
      columnMetrics: undefined,
    };
  }
}
