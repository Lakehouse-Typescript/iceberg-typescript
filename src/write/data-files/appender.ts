import type { Row } from '../../rows/index.js';
import { IcebergError } from '../../errors.js';
import { avroRowEncoder } from '../../avro/table/writer.js';
import { AesGcmFileWriter } from '../../encryption/index.js';
import type { EncryptionWriter } from '../../encryption/index.js';
import type { PartitionSpec, Schema } from '../../metadata/index.js';
import { rollingFileMetrics } from '../../metrics/index.js';
import type { ColumnMetrics } from '../../metrics/index.js';
import type { OrcWriteEncryption } from '../../orc/write/encryption.js';
import { FlatParquetRows } from '../../parquet/write/column/flat-rows.js';
import { verifySortedRows } from '../sort.js';
import type { FileSortOrder } from '../sort.js';
import type { WriteFormat } from '../index.js';

export type DataFileBatch = Row[] | FlatParquetRows;

interface EncodedBatch {
  bytes: Uint8Array;
  columnMetrics?: ReadonlyMap<number, ColumnMetrics>;
}

interface BatchEncoder {
  readonly bufferedByteLength?: bigint;
  append(
    rows: DataFileBatch,
    remainingBytes?: bigint,
    validate?: () => void,
  ): EncodedBatch | undefined;
  tryAppendParallel?(
    rows: DataFileBatch,
    signal?: AbortSignal,
  ): Promise<EncodedBatch | undefined> | undefined;
  finish(): {
    bytes?: Uint8Array | undefined;
    keyMetadata?: Uint8Array;
    splitOffsets: bigint[] | null;
    columnSizes: ReadonlyMap<number, bigint> | null;
  };
}

async function orcBatchEncoder(
  schema: Schema,
  properties: Readonly<Record<string, string>>,
  encryption?: EncryptionWriter,
  columnEncryption?: OrcWriteEncryption,
): Promise<BatchEncoder> {
  const { OrcFileWriter } = await import('../../orc/write/index.js');
  const writer = new OrcFileWriter(
    schema,
    properties,
    encryption,
    columnEncryption,
  );
  return {
    get bufferedByteLength() {
      return writer.bufferedByteLength;
    },
    append(rows, remainingBytes, validate) {
      if (rows instanceof FlatParquetRows) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Expected records for an ORC write',
        );
      }
      const bytes = writer.append(rows, remainingBytes, validate);
      if (bytes) {
        return { bytes };
      }
    },
    finish: () => writer.finish(),
  };
}

function avroBatchEncoder(
  schema: Schema,
  properties: Readonly<Record<string, string>>,
  encryption?: EncryptionWriter,
): BatchEncoder {
  const encoder = avroRowEncoder(schema, properties);
  const stream = encryption && new AesGcmFileWriter(encryption);
  let first = true;
  return {
    get bufferedByteLength() {
      return stream?.bufferedByteLength ?? 0n;
    },
    append(rows, remainingBytes, validate) {
      if (rows instanceof FlatParquetRows) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Expected records for an Avro write',
        );
      }
      const parts = [...(first ? encoder.header : []), ...encoder.append(rows)];
      if (remainingBytes !== undefined) {
        const size = parts.reduce((sum, part) => sum + BigInt(part.length), 0n);
        if ((stream?.remainingLength(size) ?? size) > remainingBytes) {
          return;
        }
      }
      validate?.();
      first = false;
      return {
        bytes: Buffer.concat(stream ? [...stream.append(parts)] : parts),
      };
    },
    finish: () => ({
      ...stream?.finish(),
      splitOffsets: null,
      columnSizes: null,
    }),
  };
}

/** Only accepted batches contribute bytes or file metadata. */
export async function dataFileAppender(
  format: WriteFormat,
  schema: Schema,
  metricsSchema: Schema,
  properties: Readonly<Record<string, string>> = {},
  sorting?: FileSortOrder,
  encryption?: EncryptionWriter,
  spec?: PartitionSpec,
  columnEncryption?: OrcWriteEncryption,
  measureBytes = false,
) {
  let encoder: BatchEncoder;
  switch (format) {
    case 'avro':
      encoder = avroBatchEncoder(schema, properties, encryption);
      break;
    case 'orc':
      encoder = await orcBatchEncoder(
        schema,
        properties,
        encryption,
        columnEncryption,
      );
      break;
    case 'parquet': {
      const { ParquetBatchEncoder } = await import(
        '../../parquet/write/index.js'
      );
      encoder = new ParquetBatchEncoder(schema, properties, encryption);
      break;
    }
  }
  const metrics = rollingFileMetrics(
    metricsSchema,
    properties,
    format,
    sorting?.order,
    spec,
    measureBytes,
  );
  let fileSize = 0n;
  let lastSortKey: readonly unknown[] | undefined;
  const accept = (
    rows: DataFileBatch,
    batch: EncodedBatch | undefined,
  ): Uint8Array | undefined => {
    if (!batch) {
      return;
    }
    metrics.addBatch(rows, batch.columnMetrics);
    fileSize += BigInt(batch.bytes.length);
    return batch.bytes;
  };
  return {
    get byteLength() {
      return fileSize;
    },
    get bufferedByteLength() {
      return encoder.bufferedByteLength ?? 0n;
    },
    get recordCount() {
      return metrics.recordCount;
    },
    append(rows: DataFileBatch, limit?: bigint): Uint8Array | undefined {
      const batch = encoder.append(
        rows,
        limit === undefined ? undefined : limit - fileSize,
        sorting &&
          (() => {
            lastSortKey = verifySortedRows(rows, sorting.ordering, lastSortKey);
          }),
      );
      return accept(rows, batch);
    },
    tryAppendParallel(
      rows: DataFileBatch,
      limit?: bigint,
      signal?: AbortSignal,
    ): Promise<Uint8Array | undefined> | undefined {
      if (limit !== undefined || sorting) {
        return;
      }
      const pending = encoder.tryAppendParallel?.(rows, signal);
      return pending?.then((batch) => {
        signal?.throwIfAborted();
        return accept(rows, batch);
      });
    },
    finish() {
      const { bytes, keyMetadata, splitOffsets, columnSizes } =
        encoder.finish();
      fileSize += BigInt(bytes?.length ?? 0);
      return {
        bytes,
        keyMetadata,
        fileSize,
        recordCount: metrics.recordCount,
        splitOffsets,
        metrics: metrics.finish(columnSizes),
      };
    },
  };
}
