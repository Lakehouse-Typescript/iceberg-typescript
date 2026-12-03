import { dataFileAppender } from './appender.js';
import type { DataFileBatch } from './appender.js';
import type { EncryptionWriter } from '../../encryption/index.js';
import type {
  StagedFileWriter,
  WritableFileIO,
} from '../../io/files/file-io.js';
import type { PartitionSpec, Schema } from '../../metadata/index.js';
import type { OrcWriteEncryption } from '../../orc/write/encryption.js';
import type { FileSortOrder } from '../sort.js';
import type { WriteFormat } from '../index.js';

interface RollingFileOptions {
  schema: Schema;
  metricsSchema: Schema;
  spec: PartitionSpec;
  properties: Readonly<Record<string, string>> | undefined;
  format: WriteFormat;
  signal: AbortSignal | undefined;
  sorting: FileSortOrder | undefined;
  encryption: EncryptionWriter | undefined;
  columnEncryption: OrcWriteEncryption | undefined;
  measureBytes: boolean;
}

/** Owns one data file across successive input buffers. */
export class RollingDataFile {
  private readonly chunks: Uint8Array[] = [];
  private staged: StagedFileWriter | undefined;
  private stagingAttempted = false;

  private constructor(
    readonly path: string,
    private readonly io: WritableFileIO,
    private readonly appender: Awaited<ReturnType<typeof dataFileAppender>>,
    private readonly signal?: AbortSignal,
  ) {}

  static async open(
    path: string,
    io: WritableFileIO,
    {
      schema, metricsSchema, spec, properties, format, signal,
      sorting, encryption, columnEncryption, measureBytes,
    }: RollingFileOptions,
  ): Promise<RollingDataFile> {
    const appender = await dataFileAppender(
      format,
      schema,
      metricsSchema,
      properties,
      sorting,
      encryption,
      spec,
      columnEncryption,
      measureBytes,
    );
    return new RollingDataFile(path, io, appender, signal);
  }

  get byteLength(): bigint {
    return this.appender.byteLength;
  }
  get bufferedByteLength(): bigint {
    return (
      this.appender.bufferedByteLength + (this.staged ? 0n : this.byteLength)
    );
  }
  get recordCount(): bigint {
    return this.appender.recordCount;
  }

  async append(rows: DataFileBatch, limit?: bigint): Promise<boolean> {
    this.signal?.throwIfAborted();
    const pending = this.appender.tryAppendParallel(rows, limit, this.signal);
    const bytes = pending ? await pending : this.appender.append(rows, limit);
    if (!bytes) {
      return false;
    }
    if (!this.stagingAttempted && this.chunks.length > 0) {
      this.stagingAttempted = true;
      this.staged = await this.io.createWriter?.(this.path, this.signal);
      if (this.staged) {
        for (const chunk of this.chunks) {
          await this.staged.append(chunk);
        }
        this.chunks.length = 0;
      }
    }
    if (bytes.length) {
      await this.appendBytes(bytes);
    }
    return true;
  }

  async finish() {
    const { bytes: footer, ...metadata } = this.appender.finish();
    if (footer) {
      await this.appendBytes(footer);
    }
    let bytes: Uint8Array | undefined;
    if (this.staged) {
      await this.staged.finish();
    } else {
      const [first] = this.chunks;
      bytes =
        first && this.chunks.length === 1
          ? first
          : Buffer.concat(this.chunks, Number(metadata.fileSize));
    }
    this.chunks.length = 0;
    return { bytes, ...metadata };
  }

  async abort(): Promise<void> {
    this.chunks.length = 0;
    await this.staged?.abort();
  }

  private async appendBytes(bytes: Uint8Array): Promise<void> {
    if (this.staged) {
      await this.staged.append(bytes);
    } else {
      this.chunks.push(bytes);
    }
  }
}
