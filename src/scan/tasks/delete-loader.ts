import { validateDeletionVectorPositions }
  from '../../deletes/deletion-vector.js';
import type {
  PositionDeletes,
  EqualityDelete,
  PositionDeleteRows,
} from '../deletes.js';
import type { ScanSourceTask, FileScanRange } from '../planning/index.js';
import type { Field } from '../../metadata/index.js';
import type { ReadProjection } from '../../io/read/projection.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { EqualityKeyIndex } from '../../deletes/equality-key-index.js';
import {
  colocatedPuffinReader,
  splitDeletionVectors,
  sharedPuffinReads,
  readVector,
} from '../delete-files/vectors.js';
import { FileContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import { checkReadLimit } from '../../io/read/limits.js';
import type { ReadAheadDemand } from '../../io/read/ahead-budget.js';
import { openRangeFile } from '../../io/files/file-io.js';
import { preloadParquetDecoder } from '../../io/read/data-file.js';
import {
  prefetchParquetOpening,
} from '../../parquet/read/file/opening-range.js';
import type { ScanContext, TaskDeleteFiles } from './types.js';
import { scanFieldPath } from './projection.js';
import { PositionDeleteStream } from '../delete-files/position-stream.js';
import {
  bareLegacyMetadataPath,
} from '../../metadata/location.js';

type DeleteReadContext = Pick<
  ScanContext<unknown, ScanSourceTask>,
  'scanIO' | 'schema' | 'options' | 'metadata' | 'signal'
>;

type PositionReaders = typeof import('../delete-files/positions.js');
type EqualityReaders = typeof import('../delete-files/equality.js');
let positionReaders: PositionReaders | undefined;
let equalityReaders: EqualityReaders | undefined;

export class TaskDeleteLoader<Task extends ScanSourceTask> {
  // Shared by tasks that prepare concurrently. Each entry holds a promise, so a
  // file is read once.
  private positionDeleteRows?: Map<
    string,
    { file: ContentFileDescriptor; rows: Promise<PositionDeleteRows> }
  >;
  private remainingPositionCache: bigint | undefined;
  private positionDeleteTargets: Map<string, Set<string> | null> | undefined;
  private equalityDeleteKeys?: Map<
    string,
    {
      file: ContentFileDescriptor;
      layout: string;
      keys: Promise<EqualityKeyIndex>;
    }
  >;
  private colocatedPuffins?: ReturnType<typeof colocatedPuffinReader>;
  private splitVectors: ReturnType<typeof splitDeletionVectors> | undefined;
  private sharedPuffins:
    ReturnType<typeof sharedPuffinReads> | null | undefined;
  private equalityDeleteKeyBytes = 0;

  constructor(
    private readonly scan: DeleteReadContext,
    private readonly tasks: readonly Task[],
    private readonly readOptions: ReadProjection,
    private readonly puffinBlobBytes: number,
    private readonly equalityDeleteKeyLimit: number,
  ) {}

  async loadDeletes(
    task: Task,
    fields: readonly Field[],
    range: FileScanRange | undefined,
    demand: ReadAheadDemand | undefined,
    readData: boolean,
  ): Promise<TaskDeleteFiles> {
    if (!readData || !demand?.decodeOnDemand) {
      return this.readDeletes(task, fields, range);
    }
    const { scanIO, signal } = this.scan;
    const { path, fileSize } = task.file;
    const source = await openRangeFile(scanIO, path, fileSize);
    if (!source) {
      return this.readDeletes(task, fields, range);
    }
    // Fetch both files together and validate deletes before decoding rows.
    const opening = prefetchParquetOpening(source, source.size, signal);
    preloadParquetDecoder();
    try {
      const deletes = await this.readDeletes(task, fields, range);
      demand.prefetchedParquet = await opening.file.read(0, source.size);
      return deletes;
    } finally {
      await opening.close();
    }
  }

  private async readDeletes(
    task: Task,
    fields: readonly Field[],
    range: FileScanRange | undefined,
  ): Promise<TaskDeleteFiles> {
    const { scanIO } = this.scan;
    const positionDeletes: PositionDeletes[] = [];
    const streamedPositionDeletes: PositionDeleteStream[] = [];
    const equalityDeletes: EqualityDelete[] = [];
    for (const { file } of task.deletes) {
      if (file.format === 'PUFFIN') {
        if (file.referencedDataFile !== task.file.path) {
          throw new IcebergError(
            'INVALID_METADATA',
            `Deletion vector ${file.path} does not reference data file ${task
              .file.path}`,
          );
        }
        // Splits of one data file share its deletion vector.
        this.sharedPuffins ??= sharedPuffinReads(scanIO, this.tasks) ?? null;
        const shared = this.sharedPuffins ?? undefined;
        const limit = this.puffinBlobBytes;
        const { metadata, options } = this.scan;
        const footerLimit = options.readLimits?.puffinFooterBytes;
        const location = metadata['format-version'] === 4
          ? metadata.location : undefined;
        const readColocated = this.colocatedPuffins ??= colocatedPuffinReader(
          scanIO, location, limit, footerLimit, this.tasks,
        );
        const vector = range || file.colocated
          ? (this.splitVectors ??= splitDeletionVectors(
              scanIO, shared, limit, readColocated, footerLimit,
            ))(file)
          : readVector(scanIO, file, shared, limit, readColocated, footerLimit);
        const bitmap = await vector;
        validateDeletionVectorPositions(bitmap, task.file.recordCount);
        positionDeletes.push(bitmap);
      } else if (file.content === FileContent.PositionDeletes) {
        const readers = positionReaders ??=
          await import('../delete-files/positions.js');
        const rows = this.positionDeletes(file, readers);
        if (rows) {
          const positions = (await rows).get(task.file.path);
          if (positions) {
            positionDeletes.push(positions);
          }
        } else {
          streamedPositionDeletes.push(
            ...this.streamPositions(file, task.file.path, readers),
          );
        }
      } else {
        const paths = equalityIdsFor(file).map((id) =>
          scanFieldPath(fields, id),
        );
        const readers = equalityReaders ??=
          await import('../delete-files/equality.js');
        const keys = await this.equalityKeys(file, paths, readers);
        equalityDeletes.push({
          paths,
          keys,
          matches: keys.bind(readers.rowKeyReaders(paths)).has,
        });
      }
    }
    return { positionDeletes, streamedPositionDeletes, equalityDeletes };
  }

  /** Reads a position delete file once per scan, keyed by data file path. */
  private positionDeletes(
    file: ContentFileDescriptor,
    readers: PositionReaders,
  ): Promise<PositionDeleteRows> | undefined {
    const { scanIO, options, signal } = this.scan;
    const cache = (this.positionDeleteRows ??= new Map());
    let cached = cache.get(file.path);
    if (!cached || !readers.samePositionDeleteFile(cached.file, file)) {
      const entries = file.recordCount + 1n;
      const remaining = this.remainingPositionCache ??
        BigInt(readers.positionDeleteCacheEntries);
      if (entries > remaining) {
        return;
      }
      this.remainingPositionCache = remaining - entries;
      const targets = isLargeSharedPositionDelete(file)
        ? this.positionTargets(file.path)
        : undefined;
      cached = {
        file,
        rows: readers.readPositionDeletes(
          scanIO,
          file,
          options.encryption,
          this.readOptions.orc,
          {
            signal, targets, readLimits: this.readOptions.readLimits,
            indexLimit: Number(file.recordCount),
          },
        ),
      };
      cache.set(file.path, cached);
    }
    return cached.rows;
  }

  private streamPositions(
    file: ContentFileDescriptor,
    target: string,
    readers: PositionReaders,
  ): PositionDeleteStream[] {
    const { scanIO, options, signal } = this.scan;
    const targets = new Set([target]);
    const paths = [target];
    const bare = file.legacyAbsolutePaths &&
      bareLegacyMetadataPath(target, file.legacyAbsolutePaths);
    if (bare) {
      paths.push(bare);
    }
    return paths.map((path) => new PositionDeleteStream(
      readers.readPositionDeleteBatches(
        scanIO, file, options.encryption, this.readOptions.orc,
        { signal, targets, readLimits: this.readOptions.readLimits },
      ),
      path,
      file.path,
    ));
  }

  /**
   * Uses one set of paths across the scan, including paths read later or by
   * another split.
   */
  private positionTargets(path: string): ReadonlySet<string> | undefined {
    if (!this.positionDeleteTargets) {
      const selections = new Map<string, Set<string> | null>();
      for (const task of this.tasks) {
        for (const { file } of task.deletes) {
          if (isLargeSharedPositionDelete(file) && !selections.has(file.path)) {
            selections.set(file.path, new Set<string>());
          }
        }
      }
      for (const task of this.tasks) {
        for (const { file } of task.deletes) {
          if (
            file.content !== FileContent.PositionDeletes ||
            file.format !== 'PARQUET'
          ) {
            continue;
          }
          const selection = selections.get(file.path);
          if (!selection) {
            continue;
          }
          selection.add(task.file.path);
          if (selection.size > 16) {
            selections.set(file.path, null);
          }
        }
      }
      this.positionDeleteTargets = selections;
    }
    return this.positionDeleteTargets.get(path) ?? undefined;
  }

  /** Reads an equality delete file's keys once per scan. */
  private equalityKeys(
    file: ContentFileDescriptor,
    paths: Field[][],
    readers: EqualityReaders,
  ): Promise<EqualityKeyIndex> {
    const { scanIO, schema, options, metadata } = this.scan;
    const layout = JSON.stringify(
      paths.map((path) => [path.map((field) => field.id), path.at(-1)?.type]),
    );
    const cache = (this.equalityDeleteKeys ??= new Map());
    let cached = cache.get(file.path);
    if (
      !cached ||
      cached.layout !== layout ||
      !readers.sameEqualityDeleteFile(cached.file, file)
    ) {
      cached = {
        file,
        layout,
        keys: readers.readEqualityKeys(
          scanIO,
          file,
          schema,
          paths,
          this.readOptions,
          options.encryption,
          metadata,
          (bytes) => {
            const total = this.equalityDeleteKeyBytes + bytes;
            checkReadLimit(
              total, this.equalityDeleteKeyLimit, 'Equality delete keys',
              'bytes', 'equalityDeleteKeyBytes',
            );
            this.equalityDeleteKeyBytes = total;
          },
        ),
      };
      cache.set(file.path, cached);
    }
    return cached.keys;
  }
}

export function equalityFieldIds(task: ScanSourceTask): Set<number> {
  const ids = new Set<number>();
  for (const { file } of task.deletes) {
    if (file.content !== FileContent.EqualityDeletes) {
      continue;
    }
    for (const id of equalityIdsFor(file)) {
      ids.add(id);
    }
  }
  return ids;
}

export function equalityIdsFor(file: ContentFileDescriptor): readonly number[] {
  if (!file.equalityIds?.length) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Missing equality field IDs for ${file.path}`,
    );
  }
  return file.equalityIds;
}

function isLargeSharedPositionDelete(file: ContentFileDescriptor): boolean {
  return (
    file.content === FileContent.PositionDeletes &&
    file.format === 'PARQUET' &&
    file.recordCount >= 8192n &&
    file.referencedDataFile == null &&
    file.keyMetadata == null
  );
}
