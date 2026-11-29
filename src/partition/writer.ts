import { IcebergError } from '../errors.js';
import type { DataFileBatch } from '../write/data-file-appender.js';
import type { RollingDataFile } from '../write/data-file-roll.js';
import type { Partition } from '../manifests/index.js';
import { targetFileSize } from '../write/rolling-writer.js';

export type PartitionWriterOptions =
  | { mode: 'bounded'; maxOpenFiles?: number }
  | { mode: 'clustered'; maxOpenFiles?: never };

const defaultOpenFiles = 8;
const maxBufferedOutputBytes = targetFileSize(undefined);

type ActiveFile = { partition: Partition; file: RollingDataFile };

/** Routes batches to rolling files and owns the lifetime of those files. */
export class PartitionFileWriters {
  private readonly active = new Map<string, ActiveFile>();
  private readonly maxOpenFiles: number;
  private readonly completed: Set<string> | undefined;
  private currentPartition: string | undefined;
  private bufferedBytes = 0n;

  constructor(
    options: PartitionWriterOptions | undefined,
    private readonly settings: {
      target: bigint;
      limit: bigint | undefined;
      maxRows: number | undefined;
      open(partition: Partition): RollingDataFile | Promise<RollingDataFile>;
      finish(partition: Partition, file: RollingDataFile): Promise<void>;
      writeBuffered(partition: Partition, rows: DataFileBatch): Promise<void>;
    },
  ) {
    if (options?.mode === 'clustered') {
      if (options.maxOpenFiles !== undefined) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'maxOpenFiles is only available in bounded mode',
        );
      }
      this.maxOpenFiles = 1;
      this.completed = new Set();
    } else {
      if (options !== undefined && options?.mode !== 'bounded') {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Invalid partition writer mode',
        );
      }
      this.maxOpenFiles = options?.maxOpenFiles ?? defaultOpenFiles;
      if (!Number.isSafeInteger(this.maxOpenFiles) || this.maxOpenFiles < 1) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'maxOpenFiles must be a positive integer',
        );
      }
    }
  }

  observe(key: string): void {
    const { completed, currentPartition } = this;
    if (!completed || key === currentPartition) {
      return;
    }
    if (completed.has(key)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Clustered partition writer input returned to a completed partition',
      );
    }
    if (currentPartition !== undefined) {
      completed.add(currentPartition);
    }
    this.currentPartition = key;
  }

  isComplete(key: string): boolean {
    return this.completed?.has(key) ?? false;
  }

  has(key: string): boolean {
    return this.active.has(key);
  }

  *order<T>(
    groups: ReadonlyMap<string, T>,
  ): Iterable<[string, T], void, unknown> {
    if (
      this.completed ||
      this.active.size === 0 ||
      this.active.size + groups.size <= this.maxOpenFiles
    ) {
      yield* groups;
      return;
    }
    const matching = new Set<string>();
    for (const key of groups.keys()) {
      if (this.active.has(key)) {
        matching.add(key);
      }
    }
    if (
      matching.size === 0 ||
      this.active.size + groups.size - matching.size <= this.maxOpenFiles
    ) {
      yield* groups;
      return;
    }
    // Feed open files before a new partition can evict them.
    for (const entry of groups) {
      if (matching.has(entry[0])) {
        yield entry;
      }
    }
    for (const entry of groups) {
      if (!matching.has(entry[0])) {
        yield entry;
      }
    }
  }

  closeBefore(key: string): Promise<void> | undefined {
    if (!this.completed) {
      return;
    }
    const oldest = this.active.keys().next();
    if (!oldest.done && oldest.value !== key) {
      return this.close(oldest.value);
    }
  }

  async append(
    key: string,
    partition: Partition,
    rows: DataFileBatch,
  ): Promise<void> {
    const { maxRows, target, limit, writeBuffered } = this.settings;
    for (let start = 0; start < rows.length;) {
      let active = this.active.get(key);
      const end =
        maxRows === undefined
          ? rows.length
          : start +
            Math.min(
              rows.length - start,
              maxRows - Number(active?.file.recordCount ?? 0n),
            );
      const batch =
        start === 0 && end === rows.length ? rows : rows.slice(start, end);
      if (!active && batch.length === maxRows) {
        await writeBuffered(partition, batch);
        start = end;
        continue;
      }
      if (active) {
        this.active.delete(key);
      } else {
        if (this.active.size >= this.maxOpenFiles) {
          const oldest = this.active.keys().next();
          if (!oldest.done) {
            await this.close(oldest.value);
          }
        }
        active = { partition, file: await this.settings.open(partition) };
      }
      this.active.set(key, active);
      const { file } = active;
      const before = file.bufferedByteLength;
      if (await file.append(batch, limit)) {
        this.bufferedBytes += file.bufferedByteLength - before;
        if (
          file.byteLength >= target ||
          (maxRows !== undefined && Number(file.recordCount) === maxRows)
        ) {
          await this.close(key);
        }
        if (this.bufferedBytes > maxBufferedOutputBytes) {
          await this.closeBufferedFiles();
        }
      } else if (file.byteLength > 0n) {
        await this.close(key);
        continue;
      } else {
        this.active.delete(key);
        await writeBuffered(partition, batch);
      }
      start = end;
    }
  }

  private async closeBufferedFiles(): Promise<void> {
  for (const [oldKey, old] of this.active) {
    if (old.file.bufferedByteLength) {
      await this.close(oldKey);
    }
    if (this.bufferedBytes <= maxBufferedOutputBytes) {
      break;
    }
  }
  }

  async close(key: string): Promise<void> {
    const active = this.active.get(key);
    if (!active) {
      return;
    }
    const bytes = active.file.bufferedByteLength;
    await this.settings.finish(active.partition, active.file);
    this.bufferedBytes -= bytes;
    this.active.delete(key);
  }

  async finish(): Promise<void> {
    for (const key of this.active.keys()) {
      await this.close(key);
    }
  }

  async abort(): Promise<void> {
    await Promise.allSettled(
      [...this.active.values()].map(({ file }) => file.abort()),
    );
    this.active.clear();
    this.bufferedBytes = 0n;
  }
}
