import { PARQUET_COMPRESSION_CODEC } from '../../../table/properties.js';
import type { Schema } from '../../../metadata/index.js';
import { parquetWriteCompression } from '../../compression.js';
import { parquetSchema } from '../../schema.js';
import { encodePartitionInWorker } from './pool.js';
import type { EncodedParquetPartition } from './fragments.js';
import { FlatParquetRows } from './flat-rows.js';
import { prepareParquetBatch } from './prepare-batch.js';
import { canEncodeWholeFlatGroup, parquetWriteSizes } from '../size.js';
import { bytesPerMebibyte } from '../../../units/bytes.js';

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

const flatPartitionWorkerTypes = new Set([
  'boolean', 'int', 'long', 'float', 'double', 'string', 'date',
]);

export function supportsFlatPartitionWorkerSchema(schema: Schema): boolean {
  return schema.fields.length > 0 && schema.fields.every(
    ({ type }) => typeof type === 'string' &&
      flatPartitionWorkerTypes.has(type),
  );
}

function estimateFlatTextBytes(
  columns: readonly { data: ArrayLike<unknown> }[],
  rowCount: number,
): number {
  let bytes = 0;
  for (const { data } of columns) {
    for (let row = 0; row < rowCount; row++) {
      const value = data[row];
      if (typeof value === 'string') {
        bytes += value.length * 3;
      } else if (value instanceof Uint8Array) {
        bytes += value.byteLength;
      }
    }
  }
  return bytes;
}

export function encodeFlatPartitionInWorker(
  schema: Schema,
  input: FlatParquetRows | unknown[],
  startSmallWorkers: boolean,
  workerLimit: number,
  properties: Readonly<Record<string, string>> = {},
): Promise<EncodedParquetPartition | undefined> | undefined {
  const flatRows = input instanceof FlatParquetRows;
  const rowCount = input.length;
  if (
    rowCount === 0 ||
    !supportsFlatPartitionWorkerSchema(schema) ||
    (flatRows && input.bufferedBytes > 4 * bytesPerMebibyte) ||
    (!flatRows && rowCount * schema.fields.length * 8 > 4 * bytesPerMebibyte) ||
    !canUseBufferedParquetWorkers(properties)
  ) {
    return;
  }
  const copyInt32Columns = schema.fields.every(
    (field) => field.required && field.type === 'int',
  );
  return encodePartitionInWorker(
    () => {
      const { fileschema, columnData } = prepareParquetBatch(
        schema,
        input,
        properties,
        false,
      );
      const textEstimate = flatRows
        ? input.knownTextEstimate
        : estimateFlatTextBytes(columnData, rowCount);
      if (textEstimate === undefined) {
        return;
      }
      if (
        rowCount * columnData.length * 8 + textEstimate >
        4 * bytesPerMebibyte
      ) {
        return;
      }
      const sizes = parquetWriteSizes(properties, false);
      if (
        !canEncodeWholeFlatGroup(
          parquetSchema({ schema: fileschema }),
          columnData,
          rowCount,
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
        count: rowCount,
        properties,
      };
    },
    startSmallWorkers || rowCount >= 8192,
    workerLimit,
    copyInt32Columns,
  );
}
