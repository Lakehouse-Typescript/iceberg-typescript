import { PARQUET_COMPRESSION_CODEC } from '../../table/properties.js';
import type { Schema } from '../../metadata/index.js';
import { parquetWriteCompression } from '../compression.js';
import { parquetSchema } from '../schema.js';
import { encodePartitionInWorker } from './column-pool.js';
import type { EncodedParquetPartition } from './column-fragments.js';
import type { FlatParquetRows } from './flat-rows.js';
import { prepareParquetBatch } from './prepare-batch.js';
import { canEncodeWholeFlatGroup, parquetWriteSizes } from './size.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export function parallelParquetColumnCount(
  schema: Schema,
  batch: FlatParquetRows,
): number {
  if (
    batch.length < 30_000 ||
    batch.bufferedBytes > 24 * bytesPerMebibyte ||
    schema.fields.length < 3 ||
    schema.fields.length > 8
  ) {
    return 0;
  }
  let count = 0;
  for (const field of schema.fields) {
    if (field.required && field.type === 'int') {
      count++;
    }
  }
  return Math.min(count, schema.fields.length - 1);
}

export function canUseBufferedParquetWorkers(
  properties: Readonly<Record<string, string>>,
): boolean {
  if (
    (
      properties[PARQUET_COMPRESSION_CODEC] ?? 'snappy'
    ).toUpperCase() !== 'SNAPPY'
  ) {
    return false;
  }
  return (
    !parquetWriteCompression(properties, false).forColumn &&
    parquetWriteSizes(properties, false).rowGroupSize >= 65_536n
  );
}

export function encodeFlatPartitionInWorker(
  schema: Schema,
  input: FlatParquetRows,
  startSmallWorkers: boolean,
  workerLimit: number,
  properties: Readonly<Record<string, string>> = {},
): Promise<EncodedParquetPartition | undefined> | undefined {
  if (
    input.length < 4096 ||
    input.bufferedBytes > 4 * bytesPerMebibyte ||
    !schema.fields.every((field) => field.required && field.type === 'int') ||
    !canUseBufferedParquetWorkers(properties)
  ) {
    return;
  }
  return encodePartitionInWorker(
    () => {
      const textEstimate = input.knownTextEstimate;
      if (textEstimate === undefined) {
        return;
      }
      const { fileschema, columnData } = prepareParquetBatch(
        schema,
        input,
        properties,
        false,
      );
      const sizes = parquetWriteSizes(properties, false);
      if (
        !canEncodeWholeFlatGroup(
          parquetSchema({ schema: fileschema }),
          columnData,
          input.length,
          sizes,
          properties,
          undefined,
          textEstimate,
        )
      ) {
        return;
      }
      return {
        schema: fileschema,
        columns: columnData,
        count: input.length,
        properties,
      };
    },
    startSmallWorkers || input.length >= 8192,
    workerLimit,
  );
}
