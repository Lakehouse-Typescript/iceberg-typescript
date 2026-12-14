import { requiredValue } from '../../required-value.js';
import type { Row } from '../../rows/index.js';
import {
  WRITE_TARGET_FILE_SIZE, PARQUET_COMPRESSION_CODEC,
} from '../../table/properties.js';
import type { Partition } from '../../manifests/index.js';
import type { DataFileBatch } from './appender.js';
import { isUnpartitioned } from '../../metadata/index.js';
import { FlatParquetRows } from '../../parquet/write/column/flat-rows.js';
import type {
  EncodedParquetPartition,
} from '../../parquet/write/column/fragments.js';
import { PartitionFileWriters } from '../../partition/writer.js';
import type { PartitionWriterOptions } from '../../partition/writer.js';
import { partitionKey } from '../../values/index.js';
import { targetFileSize } from '../rolling-writer.js';
import { isLocalFileIO } from '../../io/local/file-io.js';
import { IcebergError } from '../../errors.js';
import { copyWriteRow } from '../rows/copy.js';
import type { RewriteColumns } from '../../rows/batches.js';
import { intPartitionInput, partitionRouter } from '../partitions/routing.js';
import type { IntPartitionGroup, IntRowCount } from '../partitions/routing.js';
import type { ArrayWriteRun } from '../rows/input.js';
import { estimatedInputBytes, isImmediateRow } from '../rows/input.js';
import { BufferedFileWriter } from './buffered.js';
import type { BufferedFileSettings } from './buffered.js';
import { encodePartitionGroups } from '../partitions/workers.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

interface DataFileBufferSettings extends BufferedFileSettings {
  reuse: boolean;
  maxRowsPerFile: number | undefined;
  targetFileSizeBytes: bigint | undefined;
  partitionWriter: PartitionWriterOptions | undefined;
  inputArrayLength: number;
  fillDefaults:
    ((row: Row) => Row) | undefined;
  parquetWorkerCapacity: number;
}

const minColumnReservationRows = 16_384;
const minPackedIntReservationRows = 1_024;
const maxBufferedInputRows = 100_000;
const maxBufferedInputBytes = 32 * bytesPerMebibyte;

export type WriteGroup = { partition: Partition; rows: DataFileBatch };

/**
 * Buffers rows by partition and encodes them into data files on each flush.
 * Files roll over at the
 * table's target file size. Unpartitioned, unsorted Parquet writes buffer
 * columns instead of row objects.
 */
export class DataFileBuffer {
  buffered = 0;
  readonly flatRows: FlatParquetRows | undefined;
  readonly minArrayRows: number;
  private readonly groups = new Map<string, WriteGroup>();
  private readonly unpartitionedGroup: WriteGroup | undefined;
  private readonly route: ReturnType<typeof partitionRouter>;
  private readonly flatPartitioned: boolean;
  private readonly intPartition: ReturnType<typeof intPartitionInput>;
  private readonly partitionWorkers: boolean;
  private readonly sharePartitionColumns: boolean;
  private previousIntPartition: IntPartitionGroup | undefined;
  private intGroups: Map<number, IntPartitionGroup> | undefined;
  private readonly byteRolling: boolean;
  private readonly fileWriter: BufferedFileWriter;
  private readonly maxInputRows: number;
  private readonly writers: PartitionFileWriters;
  private bufferedBytes = 0;

  constructor(
    private readonly settings: DataFileBufferSettings,
  ) {
    const { metadata, schema, fileSchema, spec, format } = settings;
    const target = settings.targetFileSizeBytes ??
      targetFileSize(metadata.properties);
    this.writers = new PartitionFileWriters(settings.partitionWriter, {
      target,
      limit:
        settings.targetFileSizeBytes === undefined &&
          metadata.properties?.[WRITE_TARGET_FILE_SIZE] === undefined
          ? undefined
          : target,
      maxRows: settings.maxRowsPerFile,
      open: (partition) => this.fileWriter.openRolling(partition),
      finish: (partition, file) =>
        this.fileWriter.finishRolling(partition, file),
      writeBuffered: (partition, rows) =>
        this.fileWriter.writeBuffered(partition, rows),
    });
    this.route = partitionRouter(schema, spec, settings.transformResolver);
    this.fileWriter = new BufferedFileWriter(settings, target);
    const { byteRolling, hasOrdering } = this.fileWriter;
    this.byteRolling = byteRolling;
    const maxRows = settings.maxRowsPerFile ?? maxBufferedInputRows;
    this.maxInputRows = this.byteRolling
      ? Math.min(maxRows, maxBufferedInputRows)
      : maxRows;
    this.unpartitionedGroup = isUnpartitioned(spec)
      ? { partition: this.route({}).partition, rows: [] }
      : undefined;
    const flat =
      this.unpartitionedGroup !== undefined &&
      !hasOrdering &&
      format === 'parquet';
    const { fields } = fileSchema;
    this.minArrayRows =
      flat &&
      fields.length <= 8 &&
      fields.every((field) => field.type === 'int' && field.required)
        ? minPackedIntReservationRows
        : minColumnReservationRows;
    const bufferedRows = Math.min(settings.inputArrayLength, this.maxInputRows);
    const reserve = bufferedRows >= this.minArrayRows ? bufferedRows : 0;
    this.flatRows = flat
      ? FlatParquetRows.forSchema(fileSchema, reserve)
      : undefined;
    this.flatPartitioned =
      !this.unpartitionedGroup &&
      !hasOrdering &&
      format === 'parquet' &&
      FlatParquetRows.supports(fileSchema);
    this.intPartition = this.flatPartitioned
      ? intPartitionInput(fileSchema, spec)
      : undefined;
    const { useWorkers, shareColumns } = partitionEncodingOptions(
      settings, this.intPartition, this.maxInputRows,
    );
    this.partitionWorkers = useWorkers;
    this.sharePartitionColumns = shareColumns;
  }

  /**
   * Buffers a row and returns true when the buffer is full. Rows from a scan
   * batch may be reused without copying.
   */
  add(
    row: Row,
    fromScanBatch = false,
    knownPlain = false,
    snapshotRow?: Row,
  ): boolean {
    const { reuse } = this.settings;
    if (this.settings.fillDefaults) {
      row = this.settings.fillDefaults(row);
    }
    const maxRows = this.maxInputRows;
    const { flatRows, unpartitionedGroup } = this;
    if (flatRows) {
      if (fromScanBatch && reuse) {
        flatRows.pushScanned(row);
      } else {
        flatRows.push(row, reuse, knownPlain);
      }
      return (
        ++this.buffered >= maxRows ||
        (this.byteRolling && flatRows.bufferedBytes >= maxBufferedInputBytes)
      );
    }
    const ints = knownPlain ? this.intPartition : undefined;
    const captured = snapshotRow ?? ints?.capture(row);
    if (captured === true) {
      return this.addInt32(requiredValue(ints, "add ints value"));
    }
    this.previousIntPartition = undefined;
    const bufferedRow = captured ?? (reuse ? row : copyWriteRow(row));
    let group = unpartitionedGroup;
    if (!group) {
      const { partition, key } = this.route(bufferedRow);
      group = this.partitionGroup(partition, key);
    }
    if (group.rows instanceof FlatParquetRows) {
      const bytes = group.rows.bufferedBytes;
      if (reuse) {
        group.rows.pushScanned(bufferedRow);
      } else {
        group.rows.push(bufferedRow, false, true);
      }
      this.bufferedBytes += group.rows.bufferedBytes - bytes;
    } else {
      if (this.byteRolling) {
        this.bufferedBytes += estimatedInputBytes(
          bufferedRow,
          new WeakSet<object>(),
        );
      }
      group.rows.push(bufferedRow);
    }
    return (
      ++this.buffered >= maxRows ||
      (this.byteRolling && this.bufferedBytes >= maxBufferedInputBytes)
    );
  }

  private resolveIntPartition(
    ints: NonNullable<ReturnType<typeof intPartitionInput>>,
    value: number,
  ): IntPartitionGroup {
    let previous = this.previousIntPartition;
    if (previous?.value !== value) {
      const groups = (this.intGroups ??= new Map<number, IntPartitionGroup>());
      previous = groups.get(value);
      if (previous) {
        this.writers.observe(previous.key);
      } else {
        const partition = ints.partition(value);
        const key = partitionKey(partition);
        const group = this.partitionGroup(partition, key);
        if (!(group.rows instanceof FlatParquetRows)) {
          throw new IcebergError(
            'INTERNAL_ERROR',
            'Integer partition routing requires flat Parquet rows',
          );
        }
        previous = { value, key, rows: group.rows };
        if (groups.size < 64) {
          groups.set(value, previous);
        }
      }
      this.previousIntPartition = previous;
    }
    return previous;
  }

  private addInt32(
    ints: NonNullable<ReturnType<typeof intPartitionInput>>,
  ): boolean {
    this.resolveIntPartition(ints, ints.value()).rows.pushInt32(ints.values);
    this.bufferedBytes += ints.values.length * 8;
    return (
      ++this.buffered >= this.maxInputRows ||
      this.bufferedBytes >= maxBufferedInputBytes
    );
  }

  private partitionGroup(partition: Partition, key: string): WriteGroup {
    this.writers.observe(key);
    let group = this.groups.get(key);
    if (!group) {
      // The caller encodes the first partition, including single-partition
      // appends.
      const columns = this.flatPartitioned
        ? FlatParquetRows.forSchema(
            this.settings.fileSchema,
            0,
            this.sharePartitionColumns && this.groups.size > 0,
          )
        : undefined;
      group = { partition, rows: columns ?? [] };
      this.groups.set(key, group);
    }
    return group;
  }

  get canBufferArray(): boolean {
    return this.flatRows !== undefined || this.intPartition !== undefined;
  }

  addArray(
    rows: object[],
    from: number,
  ): ArrayWriteRun | undefined {
    const ints = this.intPartition;
    if (!this.flatRows && ints) {
      const { signal } = this.settings;
      if (ints.readArray) {
        const run = {
          next: from,
          full: false,
          stopped: false,
          immediate: false,
          source: undefined,
        };
        const bytesPerRow = ints.values.length * 8;
        const count: IntRowCount = (added) => {
          this.buffered += added;
          this.bufferedBytes += added * bytesPerRow;
          return Math.min(
            this.maxInputRows - this.buffered,
            Math.ceil(
              (maxBufferedInputBytes - this.bufferedBytes) / bytesPerRow,
            ),
          );
        };
        ints.readArray(
          rows,
          run,
          signal,
          (value) => this.resolveIntPartition(ints, value),
          count,
          (row, captured) => this.add(row, false, false, captured),
        );
        return run;
      }
      let next = from;
      let full = false;
      let stopped = false;
      let source: object | undefined;
      while (next < rows.length) {
        signal?.throwIfAborted();
        const row = rows[next];
        if (!isImmediateRow(row)) {
          stopped = true;
          source = row;
          break;
        }
        next++;
        const captured = ints.capture(row);
        if (
          captured === true
            ? this.addInt32(ints)
            : this.add(row, false, false, captured)
        ) {
          full = true;
          break;
        }
      }
      return { next, full, stopped, immediate: false, source };
    }
    const run = this.flatRows?.appendArray(
      rows,
      from,
      this.maxInputRows,
      maxBufferedInputBytes,
      isImmediateRow,
      this.settings.signal,
    );
    if (run) {
      this.buffered += run.next - from;
    }
    return run;
  }

  async addColumns(source: RewriteColumns): Promise<void> {
    const { signal } = this.settings;
    const maxRows = this.maxInputRows;
    const { flatRows } = this;
    if (!flatRows) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Column buffering is unavailable for this write',
      );
    }
    for (let offset = 0; offset < source.rowCount;) {
      signal?.throwIfAborted();
      const count = Math.min(
        maxRows - this.buffered,
        source.rowCount - offset,
        this.byteRolling ? 4096 : maxRows,
      );
      flatRows.appendColumns(source, count);
      offset += count;
      this.buffered += count;
      if (
        this.buffered === maxRows ||
        (this.byteRolling && flatRows.bufferedBytes >= maxBufferedInputBytes)
      ) {
        await this.flush();
      }
    }
  }

  async flush(final = false): Promise<void> {
    const { signal } = this.settings;
    const { flatRows, unpartitionedGroup } = this;
    signal?.throwIfAborted();
    if (!this.buffered) {
      return;
    }
    if (unpartitionedGroup) {
      await this.flushGroup('', unpartitionedGroup, final);
    } else {
      const groups = final ? this.groups : this.writers.order(this.groups);
      const pending = final && this.partitionWorkers
        ? await encodePartitionGroups(
            this.settings, this.groups, this.writers, this.bufferedBytes,
          )
        : undefined;
      this.intGroups?.clear();
      this.previousIntPartition = undefined;
      for (const [key, group] of groups) {
        const job = pending?.files.get(key);
        const file = job && (await job);
        if (pending && job) {
          pending.files.delete(key);
          pending.schedule();
        }
        await this.flushGroup(key, group, final, file);
        this.groups.delete(key);
      }
    }
    flatRows?.clear(!final);
    if (unpartitionedGroup) {
      unpartitionedGroup.rows = [];
    }
    this.buffered = 0;
    this.bufferedBytes = 0;
  }

  async finish(): Promise<void> {
    await this.flush(true);
    await this.writers.finish();
  }

  abandon(): Promise<void> {
    return this.writers.abort();
  }

  private async flushGroup(
    key: string,
    group: WriteGroup,
    final: boolean,
    file?: EncodedParquetPartition,
  ): Promise<void> {
    const { partition } = group;
    const rows = this.flatRows ?? group.rows;
    if (this.byteRolling) {
      const complete = this.writers.isComplete(key);
      const closing = this.writers.closeBefore(key);
      if (closing) {
        await closing;
      }
      if ((!final && !complete) || this.writers.has(key)) {
        await this.writers.append(key, partition, rows);
        if (complete) {
          await this.writers.close(key);
        }
        return;
      }
    }
    await this.fileWriter.writeBuffered(partition, rows, file);
  }
}

function partitionEncodingOptions(
  settings: DataFileBufferSettings,
  intPartition: ReturnType<typeof intPartitionInput>,
  maxInputRows: number,
) {
  const { metadata } = settings;
  const useWorkers =
    settings.parquetWorkerCapacity > 0 &&
    isLocalFileIO(settings.io) &&
    !settings.encryption &&
    !settings.partitionWriter &&
    !settings.signal &&
    metadata.properties?.[WRITE_TARGET_FILE_SIZE] === undefined;
  const shareColumns =
    intPartition !== undefined &&
    useWorkers &&
    maxInputRows >= 4096 &&
    (settings.inputArrayLength === 0 || settings.inputArrayLength >= 8192) &&
    (
      metadata.properties?.[PARQUET_COMPRESSION_CODEC] ?? 'snappy'
    ).toUpperCase() === 'SNAPPY';
  return { useWorkers, shareColumns };
}
