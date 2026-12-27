import { IcebergError } from '../../errors.js';
import type { EncryptionWriter } from '../../encryption/index.js';
import type { Schema, SchemaInput } from '../../metadata/index.js';
import { cloneSchema } from '../../metadata/schema/schema.js';
import type { ColumnMetrics } from '../../metrics/index.js';
import { awaitWithSignal } from '../../runtime/abort.js';
import { bytesPerKibibyte, bytesPerMebibyte } from '../../units/bytes.js';
import { parquetWriteCompression } from '../compression.js';
import { ParquetEncryptionSizeError } from '../encryption/modules.js';
import { EncryptedParquetAppender } from '../encryption/write.js';
import { parquetSchema } from '../schema.js';
import type { KeyValue } from '../types.js';
import { configureParquetBlooms } from './encoding/bloom.js';
import { parallelParquetColumnCount } from './column/buffered-workers.js';
import { ByteWriter } from './pages/byte-writer.js';
import {
  appendColumnFragments,
  finishParquetFile,
} from './column/fragments.js';
import type { ColumnFragment } from './column/fragments.js';
import {
  encodeColumnsInParallel,
  hasIdleParquetWriteWorkers,
} from './column/pool.js';
import { ParquetWriter } from './file-writer.js';
import type { FlatParquetRows } from './column/flat-rows.js';
import { writeGeospatialStatistics } from './geospatial-statistics.js';
import {
  parquetFileLayout,
  parquetWriterMetrics,
} from './layout.js';
import type { WrittenParquetMetadata } from './layout.js';
import {
  prepareParquetBatch,
  type ParquetColumnBatch,
  type VariantLayouts,
} from './column/prepare-batch.js';
import {
  canEncodeWholeFlatGroup,
  writeSinglePageOffsetIndexes,
  ParquetDataSizeLimitError,
  parquetWriteSizes,
  writeSizedRowGroups,
} from './size.js';

export {
  canUseBufferedParquetWorkers,
  encodeFlatPartitionInWorker,
  parallelParquetColumnCount,
} from './column/buffered-workers.js';
export { waitForIdleParquetWriteWorkers } from './column/pool.js';

export function encodeParquet(
  schema: SchemaInput,
  input: unknown[],
  properties: Readonly<Record<string, string>> = {},
  deleteFile = false,
): Uint8Array {
  return encodeParquetForRoll(
    cloneSchema(schema), input, properties, deleteFile,
  ).bytes;
}

export function encodeParquetMetadata(
  schema: Schema,
  rows: unknown[],
  metadata: readonly KeyValue[],
  properties: Readonly<Record<string, string>> = {},
): Uint8Array {
  return encodeParquetForRoll(
    schema,
    rows,
    properties,
    false,
    undefined,
    metadata,
  ).bytes;
}

export function encodeParquetForRoll(
  schema: Schema,
  input: unknown[] | ParquetColumnBatch,
  properties: Readonly<Record<string, string>> = {},
  deleteFile = false,
  fileLimit?: bigint,
  metadata?: readonly KeyValue[],
): { bytes: Uint8Array; metadata: WrittenParquetMetadata } {
  const compression = parquetWriteCompression(properties, deleteFile);
  const sizes = parquetWriteSizes(properties, deleteFile);
  if (
    fileLimit !== undefined &&
    !sizes.trackUncompressed &&
    fileLimit < sizes.rowGroupSize
  ) {
    sizes.rowGroupSize = fileLimit;
  }
  const rowCount = input.length;
  const {
    fileschema,
    crsDefinitions,
    geospatial,
    shreddedVariants,
    columnData,
  } = prepareParquetBatch(schema, input, properties, deleteFile);
  const initialBytes = Math.min(
    4 * bytesPerKibibyte,
    Math.max(bytesPerKibibyte, rowCount * fileschema.length * 4),
  );
  const rawBinary = rowCount >= 4_096 &&
    compression.file.codec === 'UNCOMPRESSED' &&
    fileschema.some(({ type, logical_type: logicalType }) =>
      type === 'BYTE_ARRAY' && logicalType === undefined,
    );
  const bytes = new ByteWriter(
    initialBytes, rawBinary ? 16 * bytesPerMebibyte : undefined,
  );
  const kvMetadata: KeyValue[] = Array.from(crsDefinitions, ([key, value]) => ({
    key,
    value,
  }));
  if (metadata) {
    kvMetadata.push(...metadata);
  }
  const writer = new ParquetWriter({
    writer: bytes,
    schema: fileschema,
    ...compression.file,
    ...(kvMetadata.length ? { kvMetadata } : {}),
  });
  writeSizedRowGroups(writer, bytes, columnData, rowCount, sizes, properties, {
    geospatial,
    shreddedVariants,
    columnCompression: compression.forColumn,
    fileLimit,
  });
  if (geospatial.size) {
    writeGeospatialStatistics(
      writer.rowGroups,
      fileschema,
      columnData,
      properties,
    );
  }
  finishParquetFile(writer, columnData, properties);
  return {
    bytes: new Uint8Array(bytes.takeBuffer()),
    metadata: {
      schema: fileschema,
      row_groups: writer.rowGroups,
      num_rows: writer.rowCount,
    },
  };
}

interface BatchOutput {
  bytes: Uint8Array;
  columnMetrics: ReadonlyMap<number, ColumnMetrics>;
}

/**
 * Encodes complete row groups while keeping the physical schema and footer for
 * the whole file.
 */
export class ParquetBatchEncoder {
  private static completedEligibleFile = false;
  private readonly canStartWorkers = ParquetBatchEncoder.completedEligibleFile;
  private readonly bytes = new ByteWriter();
  private readonly compression: ReturnType<typeof parquetWriteCompression>;
  private readonly sizes: ReturnType<typeof parquetWriteSizes>;
  private readonly encrypted: EncryptedParquetAppender | undefined;
  private writer: ParquetWriter | undefined;
  private estimatedGroupRows: number | undefined;
  private variantLayouts: VariantLayouts | undefined;
  private eligibleForWorkers = false;

  constructor(
    private readonly schema: Schema,
    private readonly properties: Readonly<Record<string, string>>,
    encryption?: EncryptionWriter,
  ) {
    this.compression = parquetWriteCompression(properties, false);
    this.sizes = parquetWriteSizes(properties, false);
    this.encrypted = encryption && new EncryptedParquetAppender(encryption);
  }

  tryAppendParallel(
    input: unknown[] | FlatParquetRows,
    signal?: AbortSignal,
  ): Promise<BatchOutput | undefined> | undefined {
    if (
      Array.isArray(input) ||
      this.encrypted ||
      this.compression.file.codec !== 'SNAPPY' ||
      this.compression.forColumn ||
      this.sizes.rowGroupSize < 65_536n
    ) {
      return;
    }
    const requiredInts = parallelParquetColumnCount(this.schema, input);
    if (!requiredInts) {
      return;
    }
    this.eligibleForWorkers = true;
    if (!this.canStartWorkers || !hasIdleParquetWriteWorkers(requiredInts)) {
      return;
    }
    const textEstimate = input.knownTextEstimate;
    const prepared = prepareParquetBatch(
      this.schema,
      input,
      this.properties,
      false,
    );
    const { fileschema, columnData } = prepared;
    if (
      !canEncodeWholeFlatGroup(
        parquetSchema({ schema: fileschema }),
        columnData,
        input.length,
        this.sizes,
        this.properties,
        this.estimatedGroupRows,
        textEstimate,
      )
    ) {
      return;
    }
    const pending = encodeColumnsInParallel({
      schema: fileschema,
      columns: columnData,
      count: input.length,
      properties: this.properties,
    });
    if (!pending) {
      return;
    }
    return awaitWithSignal(pending, signal).then((fragments) => {
      signal?.throwIfAborted();
      return this.appendBatch(
        input.length,
        prepared,
        this.variantLayouts ?? new Map(),
        undefined,
        undefined,
        fragments,
      );
    });
  }

  append(
    input: unknown[] | FlatParquetRows,
    remainingBytes?: bigint,
    validate?: () => void,
  ): BatchOutput | undefined {
    const variantLayouts: VariantLayouts = this.variantLayouts ?? new Map();
    const prepared = prepareParquetBatch(
      this.schema,
      input,
      this.properties,
      false,
      variantLayouts,
    );
    return this.appendBatch(
      input.length,
      prepared,
      variantLayouts,
      remainingBytes,
      validate,
    );
  }

  private appendBatch(
    rowCount: number,
    prepared: ReturnType<typeof prepareParquetBatch>,
    variantLayouts: VariantLayouts,
    remainingBytes?: bigint,
    validate?: () => void,
    fragments?: readonly ColumnFragment[],
  ): BatchOutput | undefined {
    const {
      fileschema,
      crsDefinitions,
      geospatial,
      shreddedVariants,
      columnData,
    } = prepared;
    const bytes = this.encrypted ? new ByteWriter() : this.bytes;
    const start = bytes.offset;
    const writer =
      this.writer ??
      new ParquetWriter({
        writer: bytes,
        schema: fileschema,
        ...this.compression.file,
        ...(crsDefinitions.size && {
          kvMetadata: Array.from(crsDefinitions, ([key, value]) => ({
            key,
            value,
          })),
        }),
      });
    const firstGroup = writer.rowGroups.length;
    const firstRow = writer.rowCount;
    let estimatedGroupRows: number | undefined;
    const rollback = () => {
      bytes.offset = start;
      writer.rowGroups.length = firstGroup;
      writer.rowCount = firstRow;
      writer.pendingIndexes.length = 0;
    };
    try {
      const parallel =
        fragments &&
        appendColumnFragments(
          writer,
          fragments,
          rowCount,
          this.sizes.rowGroupSize,
          this.sizes.trackUncompressed,
        );
      if (parallel === undefined) {
        estimatedGroupRows = writeSizedRowGroups(
          writer,
          bytes,
          columnData,
          rowCount,
          this.sizes,
          this.properties,
          {
            geospatial,
            shreddedVariants,
            columnCompression: this.compression.forColumn,
            fileLimit: remainingBytes,
            previousGroupRows: this.estimatedGroupRows,
          },
        );
      } else if (!this.sizes.trackUncompressed) {
        estimatedGroupRows = Math.min(
          rowCount * 2,
          Math.max(
            1,
            Math.floor(
              rowCount *
                (Number(this.sizes.rowGroupSize) /
                  Math.max(1, Number(parallel))),
            ),
          ),
        );
      }
    } catch (error) {
      rollback();
      if (!(error instanceof ParquetDataSizeLimitError)) {
        throw error;
      }
      return;
    }
    if (geospatial.size) {
      writeGeospatialStatistics(
        writer.rowGroups.slice(firstGroup),
        fileschema,
        columnData,
        this.properties,
      );
    }
    configureParquetBlooms(
      writer,
      fileschema,
      columnData,
      this.properties,
      firstGroup,
    );
    writeSinglePageOffsetIndexes(writer, firstGroup);
    writer.writeIndexes();
    const output = this.finishBatch(
      bytes, writer, rollback, estimatedGroupRows, remainingBytes, validate,
    );
    if (!output) {
      return;
    }
    this.variantLayouts = variantLayouts;
    const columnMetrics = parquetWriterMetrics(
      {
        schema: writer.schema,
        row_groups: writer.rowGroups.slice(firstGroup),
        num_rows: writer.rowCount - firstRow,
      },
      parquetSchema({ schema: writer.schema }),
    );
    return { bytes: output, columnMetrics };
  }

  private finishBatch(
    bytes: ByteWriter,
    writer: ParquetWriter,
    rollback: () => void,
    estimatedGroupRows: number | undefined,
    remainingBytes?: bigint,
    validate?: () => void,
  ): Uint8Array | undefined {
    if (this.encrypted) {
      writer.finish();
      try {
        const parts = this.encrypted.append(
          bytes.getBytes(),
          remainingBytes,
          validate,
        );
        if (!parts) {
          return;
        }
        return Buffer.concat(parts);
      } catch (error) {
        if (!(error instanceof ParquetEncryptionSizeError)) {
          throw error;
        }
        return;
      }
    }

    if (remainingBytes !== undefined) {
      // Size limits include the final footer. Keep the data pages for the
      // next batch.
      const end = bytes.offset;
      writer.finish();
      const fits = BigInt(bytes.offset) <= remainingBytes;
      bytes.offset = end;
      if (!fits) {
        rollback();
        return;
      }
    }
    try {
      validate?.();
    } catch (error) {
      rollback();
      throw error;
    }
    this.writer = writer;
    if (remainingBytes === undefined) {
      this.estimatedGroupRows = estimatedGroupRows;
    }
    return bytes.drain();
  }

  finish(): {
    bytes: Uint8Array;
    keyMetadata?: Uint8Array;
    splitOffsets: bigint[];
    columnSizes: ReadonlyMap<number, bigint>;
  } {
    if (this.encrypted) {
      return this.encrypted.finish();
    }
    const writer = this.writer;
    if (!writer) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot finish an empty Parquet file',
      );
    }
    writer.finish();
    const { splitOffsets, columnSizes } = parquetFileLayout({
      schema: writer.schema,
      row_groups: writer.rowGroups,
      num_rows: writer.rowCount,
    });
    // Keep worker startup off the first eligible file's append path.
    if (this.eligibleForWorkers) {
      ParquetBatchEncoder.completedEligibleFile = true;
    }
    return { bytes: this.bytes.drain(), splitOffsets, columnSizes };
  }
}
