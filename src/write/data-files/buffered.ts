import type { Row } from '../../rows/index.js';
import { WRITE_TARGET_FILE_SIZE } from '../../table/properties.js';
import { randomUUID } from 'node:crypto';
import {
  dataLocation,
  partitionDirectory,
} from '../../io/locations/data-location.js';
import type { DataFileBatch } from './appender.js';
import { RollingDataFile } from './roll.js';
import type { EncryptionWriter } from '../../encryption/index.js';
import { IcebergError } from '../../errors.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import { FileContent } from '../../manifests/index.js';
import type {
  ContentFileDescriptor, Partition,
} from '../../manifests/index.js';
import type { PartitionSpec, Schema, SortOrder, TableMetadata }
  from '../../metadata/index.js';
import {
  canWriteSortOrder,
  usesV4RootManifests,
} from '../../metadata/partitioning/layout.js';
import { fileMetricsWriter } from '../../metrics/index.js';
import type { ColumnMetrics } from '../../metrics/index.js';
import type {
  OrcColumnEncryptionOptions,
  OrcWriteEncryption,
} from '../../orc/write/encryption.js';
import type {
  EncodedParquetPartition,
} from '../../parquet/write/column/fragments.js';
import { FlatParquetRows } from '../../parquet/write/column/flat-rows.js';
import { encodeRolledFiles } from '../rolling-writer.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import { awaitWithSignal } from '../../runtime/abort.js';
import { rowOrdering, sortRows, verifySortedRows } from '../sort.js';
import type { FileSortOrder } from '../sort.js';
import type { DataFileWrites } from './writes.js';
import { writeFileFormat } from '../format.js';
import type { WriteFormat } from '../types.js';

export interface BufferedFileSettings {
  metadata: TableMetadata;
  schema: Schema;
  fileSchema: Schema;
  spec: PartitionSpec;
  format: WriteFormat;
  tableLocation: string;
  encryption: EncryptionWriter | undefined;
  signal: AbortSignal | undefined;
  orcEncryption?: OrcColumnEncryptionOptions;
  writes: DataFileWrites;
  io: WritableFileIO;
  sortedInput: boolean | undefined;
  transformResolver: TransformResolver | undefined;
  preserveInputOrder: boolean;
  parquet: typeof import('../../parquet/write/index.js') | undefined;
}

type BufferedDataFile = {
  rows: DataFileBatch;
  bytes: Uint8Array;
  keyMetadata: Uint8Array | null;
  splitOffsets: bigint[] | null;
  columnSizes: Map<number, bigint> | null;
  columnMetrics?: ReadonlyMap<number, ColumnMetrics> | undefined;
};

export class BufferedFileWriter {
  readonly byteRolling: boolean;
  readonly hasOrdering: boolean;
  private readonly partitionPath: (partition: Partition) => string;
  private readonly location: (filename: string, partition?: string) => string;
  private readonly order: SortOrder | undefined;
  private readonly sort: ReturnType<typeof rowOrdering>;
  private readonly verifiedSort: FileSortOrder | undefined;
  private readonly metrics: ReturnType<typeof fileMetricsWriter>;

  constructor(
    private readonly settings: BufferedFileSettings,
    private readonly target: bigint,
  ) {
    const { metadata, schema, spec, format, tableLocation } = settings;
    this.partitionPath = partitionDirectory(
      schema,
      spec,
      settings.transformResolver,
    );
    this.location = dataLocation(metadata, tableLocation);
    const order = settings.preserveInputOrder
      ? undefined
      : metadata['sort-orders']?.find(
          (order) => order['order-id'] === metadata['default-sort-order-id'],
        );
    const ordering = order &&
      canWriteSortOrder(schema, order, metadata['format-version'])
      ? rowOrdering(schema, order, settings.transformResolver,
        settings.sortedInput !== true)
      : undefined;
    this.order = ordering ? order : undefined;
    this.verifiedSort =
      settings.sortedInput === true && this.order && ordering
        ? { order: this.order, ordering }
        : undefined;
    this.sort = this.verifiedSort ? undefined : ordering;
    this.metrics = fileMetricsWriter(schema, metadata.properties, this.order, {
      format,
      spec,
      measureBytes: usesV4RootManifests(metadata),
    });
    this.byteRolling = !this.sort;
    this.hasOrdering = ordering !== undefined;
  }

  async writeBuffered(
    partition: Partition,
    batch: DataFileBatch,
    workerFile?: EncodedParquetPartition,
  ): Promise<void> {
    const { metadata, fileSchema, format, encryption, writes, parquet } =
      this.settings;
    if (this.settings.orcEncryption) {
      if (batch instanceof FlatParquetRows) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Expected records for an ORC write',
        );
      }
      await this.writeEncryptedOrc(
        partition,
        this.sort ? sortRows(batch, this.sort) : batch,
      );
      return;
    }
    const properties = metadata.properties ?? {};
    if (
      parquet &&
      !workerFile &&
      batch instanceof FlatParquetRows &&
      batch.length >= 30_000 &&
      !encryption &&
      properties[WRITE_TARGET_FILE_SIZE] === undefined &&
      parquet.parallelParquetColumnCount(fileSchema, batch) &&
      parquet.canUseBufferedParquetWorkers(properties)
    ) {
      const file = await this.openRolling(partition);
      if (await file.append(batch)) {
        const result = await file.finish();
        if (result.fileSize <= this.target) {
          await this.writeRollingResult(partition, file.path, result);
          return;
        }
      }
    }
    const { sort, order } = this;
    const directory = this.partitionPath(partition);
    let encoded:
      | Iterable<BufferedDataFile, void, unknown>
      | AsyncIterable<BufferedDataFile, void, unknown>;
    if (workerFile && BigInt(workerFile.bytes.length) <= this.target) {
      encoded = [
        {
          rows: batch,
          bytes: workerFile.bytes,
          keyMetadata: null,
          ...workerFile.layout,
        },
      ];
    } else if (batch instanceof FlatParquetRows) {
      encoded = (
        await import('../../parquet/write/rolling.js')
      ).encodeRolledParquetFiles(
        fileSchema,
        batch,
        metadata.properties,
        this.target,
        encryption,
      );
    } else {
      encoded = encodeRolledFiles(
        fileSchema,
        sort ? sortRows(batch, sort) : batch,
        format,
        metadata.properties,
        this.target,
        encryption,
      );
    }
    for await (const {
      rows,
      bytes,
      keyMetadata,
      splitOffsets,
      columnSizes,
      columnMetrics,
    } of encoded) {
      if (this.verifiedSort) {
        verifySortedRows(rows, this.verifiedSort.ordering);
      }
      const file: ContentFileDescriptor = {
        path: this.location(`${randomUUID()}.${format}`, directory),
        format: writeFileFormat[format],
        content: FileContent.Data,
        partition,
        recordCount: BigInt(rows.length),
        fileSize: BigInt(bytes.length),
        sortOrderId: order?.['order-id'] ?? 0,
        splitOffsets,
        keyMetadata,
        ...this.metrics(rows, columnSizes, columnMetrics),
        ...(metadata['format-version'] === 4 && { tightStats: true }),
      };
      await writes.write(file, bytes);
    }
  }

  private async writeEncryptedOrc(
    partition: Partition,
    rows: Row[],
  ): Promise<void> {
    const ends = [rows.length];
    let start = 0;
    for (let end = ends.pop(); end !== undefined; end = ends.pop()) {
      const batch =
        start === 0 && end === rows.length ? rows : rows.slice(start, end);
      const file = await this.openRolling(partition);
      if (
        await file.append(batch, batch.length > 1 ? this.target : undefined)
      ) {
        await this.finishRolling(partition, file);
        start = end;
      } else {
        await file.abort();
        ends.push(end, start + Math.floor(batch.length / 2));
      }
    }
  }

  async openRolling(partition: Partition): Promise<RollingDataFile> {
    const {
      io,
      fileSchema,
      schema,
      spec,
      metadata,
      format,
      signal,
      encryption,
      orcEncryption,
    } = this.settings;
    const path = this.location(
      `${randomUUID()}.${format}`,
      this.partitionPath(partition),
    );
    let columnEncryption: OrcWriteEncryption | undefined;
    if (orcEncryption) {
      const { prepareOrcColumnEncryption } =
        await import('../../orc/write/index.js');
      columnEncryption = await awaitWithSignal(
        prepareOrcColumnEncryption(fileSchema, orcEncryption),
        signal,
      );
    }
    return RollingDataFile.open(path, io, {
      schema: fileSchema,
      metricsSchema: schema,
      spec,
      properties: metadata.properties,
      format,
      signal,
      sorting: this.verifiedSort,
      encryption,
      columnEncryption,
      measureBytes: usesV4RootManifests(metadata),
    });
  }

  async finishRolling(
    partition: Partition,
    file: RollingDataFile,
  ): Promise<void> {
    await this.writeRollingResult(partition, file.path, await file.finish());
  }

  private async writeRollingResult(
    partition: Partition,
    path: string,
    result: Awaited<ReturnType<RollingDataFile['finish']>>,
  ): Promise<void> {
    const { bytes, keyMetadata, fileSize, recordCount, splitOffsets, metrics } =
      result;
    const { format, metadata, writes } = this.settings;
    const data: ContentFileDescriptor = {
      path,
      format: writeFileFormat[format],
      content: FileContent.Data,
      partition,
      recordCount,
      fileSize,
      splitOffsets,
      ...(keyMetadata && { keyMetadata }),
      sortOrderId: this.order?.['order-id'] ?? 0,
      ...metrics,
      ...(metadata['format-version'] === 4 && { tightStats: true }),
    };
    if (bytes) {
      await writes.write(data, bytes);
    } else {
      await writes.drain();
      writes.files.push(data);
    }
  }
}
