import { IcebergError } from '../errors.js';
import { cleanupFileKey } from '../io/files/identity.js';
import {
  checkedRangeReader,
  checksRangeSize,
  cleanupFiles,
  localPathResolvers,
} from '../io/files/file-io.js';
import type { StagedFileWriter, WritableFileIO } from '../io/files/file-io.js';
import type { TableMetadata } from '../metadata/index.js';
import { isStatisticsPath, tableStatisticsEntries }
  from '../metadata/metrics/statistics.js';

export class TransactionFiles {
  readonly io: WritableFileIO;
  private open = true;
  private readonly created: Map<string, string>;
  private readonly writes: Set<Promise<unknown>>;
  private readonly stages: Set<StagedFileWriter>;
  private readonly dependencies: Map<string, string[]>;
  private readonly aliases: Map<string, string>;

  constructor(
    private readonly storage: WritableFileIO,
    private readonly identity: (path: string) => string = (path) => path,
    shared?: TransactionFiles,
  ) {
    this.created = shared?.created ?? new Map();
    this.writes = shared?.writes ?? new Set();
    this.stages = shared?.stages ?? new Set();
    this.dependencies = shared?.dependencies ?? new Map();
    this.aliases = shared?.aliases ?? new Map();
    const { readRange, size } = storage;
    this.io = {
      read: (path, signal) => {
        this.assertOpen();
        return storage.read(path, signal);
      },
      ...(readRange && {
        readRange: checkedRangeReader(
          (path, ...range) => {
            this.assertOpen();
            return readRange.call(storage, path, ...range);
          },
          (path) => checksRangeSize(storage, path),
        ),
      }),
      ...(size && {
        size: (path: string, signal?: AbortSignal) => {
          this.assertOpen();
          return size.call(storage, path, signal);
        },
      }),
      write: (path, bytes, signal) => {
        this.assertOpen();
        return this.track(this.write(path, bytes, signal));
      },
      ...(storage.createWriter && {
        createWriter: (path: string, signal?: AbortSignal) => {
          this.assertOpen();
          return this.track(this.createWriter(path, signal));
        },
      }),
      delete: async (path) => {
        const key = this.identity(path);
        const created = this.created.get(key);
        if (created !== undefined) {
          await storage.delete(created);
          this.created.delete(key);
        }
      },
    };
    const resolvePath = localPathResolvers.get(storage);
    if (resolvePath) {
      localPathResolvers.set(this.io, (location) => {
        this.assertOpen();
        return resolvePath(location);
      });
    }
  }

  fork(storage: WritableFileIO): TransactionFiles {
    return new TransactionFiles(storage, this.identity, this);
  }

  assertOpen(): void {
    if (!this.open) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Table transaction is closed',
      );
    }
  }

  close(): void {
    this.open = false;
  }

  addDependencies(path: string, dependencies: string[]): void {
    this.dependencies.set(this.identity(path), dependencies);
  }

  addAlias(path: string, resolved: string): void {
    this.aliases.set(path, this.identity(resolved));
  }

  private async write(
    path: string,
    bytes: Uint8Array,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.storage.write(path, bytes, signal);
    this.created.set(this.identity(path), path);
    this.assertOpen();
  }

  private track<T>(write: Promise<T>): Promise<T> {
    const pending = write.finally(() => this.writes.delete(pending));
    this.writes.add(pending);
    return pending;
  }

  private async createWriter(
    path: string,
    signal?: AbortSignal,
  ): Promise<StagedFileWriter | undefined> {
    const writer = await this.storage.createWriter?.(path, signal);
    if (!writer) {
      this.assertOpen();
      return;
    }
    const key = this.identity(path);
    let finished = false;
    let aborting: Promise<void> | undefined;
    const stage: StagedFileWriter = {
      append: (bytes) => {
        this.assertOpen();
        return this.track(writer.append(bytes));
      },
      finish: () => {
        this.assertOpen();
        return this.track(
          writer.finish().then(() => {
            finished = true;
            this.created.set(key, path);
            this.stages.delete(stage);
            this.assertOpen();
          }),
        );
      },
      abort: () =>
        (aborting ??= this.track(
          writer
            .abort()
            .then(() => {
              if (finished) {
                this.created.delete(key);
              }
            })
            .finally(() => this.stages.delete(stage)),
        )),
    };
    if (!this.open) {
      await stage.abort().catch(() => {});
      this.assertOpen();
    }
    this.stages.add(stage);
    return stage;
  }

  async cleanup(...committed: (TableMetadata | undefined)[]): Promise<void> {
    await Promise.allSettled(this.writes);
    await Promise.allSettled([...this.stages].map((stage) => stage.abort()));
    const retained = new Set<string>();
    const pending = committed.flatMap((metadata) => [
      ...(metadata?.snapshots ?? []).flatMap((snapshot) => {
        if (snapshot['root-manifest']) {
          return [snapshot['root-manifest']];
        }
        if (snapshot['manifest-list']) {
          return [snapshot['manifest-list']];
        }
        return snapshot.manifests ?? [];
      }),
      ...tableStatisticsEntries(metadata).filter(isStatisticsPath)
        .map((file) => file['statistics-path']),
      ...(metadata?.['partition-statistics'] ?? []).map(
        (file) => file['statistics-path'],
      ),
    ]);
    // Apply cloud aliases only to reachability. Each staged write keeps its
    // original location and ownership.
    const dependencies = pending.length
      ? Map.groupBy(this.dependencies, ([key]) => cleanupFileKey(key))
      : undefined;
    for (let path = pending.pop(); path !== undefined; path = pending.pop()) {
      const key = cleanupFileKey(this.aliases.get(path) ?? this.identity(path));
      if (retained.has(key)) {
        continue;
      }
      retained.add(key);
      for (const [, children] of dependencies?.get(key) ?? []) {
        for (const child of children) {
          pending.push(child);
        }
      }
    }
    await cleanupFiles(
      this.storage,
      [...this.created].flatMap(([key, path]) =>
        retained.has(cleanupFileKey(key)) ? [] : [path],
      ),
    );
    this.created.clear();
    this.dependencies.clear();
    this.aliases.clear();
  }
}
