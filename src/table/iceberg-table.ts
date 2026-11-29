import { tableScanOutput } from '../scan/table-output.js';
import type { ColumnOutput } from '../scan/table-output.js';
import type {
  DataFileDescriptor,
  DescribeDataFileOptions,
} from '../write/append/index.js';
import type {
  ChangelogEntry,
  ChangelogScanOptions,
} from '../scan/changelog.js';
import type {
  CompactionPlan,
  CompactionPlanOptions,
} from '../maintenance/compact.js';
import { deferredRead } from '../io/file-io.js';
import type { FileIO } from '../io/file-io.js';
import type {
  IncrementalAppendPlanOptions,
  IncrementalAppendScanOptions,
} from '../scan/incremental.js';
import {
  isBuiltInLocalRead,
  isLocalFileIO,
  localFileIO,
} from '../io/local/file-io.js';
import type { ManifestFile } from '../manifests/index.js';
import { parseMetadata, schemaFor } from '../metadata/index.js';
import type {
  LongLike,
  ParseMetadataOptions,
  Schema,
  TableMetadata,
} from '../metadata/index.js';
import type {
  MetadataScanOptions,
  MetadataTableRows,
  MetadataTableType,
} from '../metadata-tables/index.js';
import type {
  ComputePartitionStatisticsOptions,
  PartitionStatistics,
  PartitionStatisticsScanOptions,
  ReadPartitionStatisticsOptions,
} from '../partition-statistics/index.js';
import type { PuffinBlob, PuffinFile } from '../puffin/index.js';
import type { ScanAggregate, ScanAggregateValue } from '../scan/aggregates.js';
import {
  registerLocalScanManifestCache,
  scanManifestCacheFor,
} from '../scan/manifest-cache.js';
import type { ScanManifestCache } from '../scan/manifest-cache.js';
import { registerRemoteManifestListCache }
  from '../scan/planning/manifest-list-cache.js';
import {
  prefersRangeReadAhead, scanNeedsCancellation,
} from '../scan/options.js';
import type {
  ColumnPartitionObservers,
  ColumnScanOptions,
  CountRowsOptions,
  RowBatchScanOptions,
  ScanOptions,
} from '../scan/options.js';
import type { ColumnBatch } from '../scan/output.js';
import type { FileScanTask, PlanOptions } from '../scan/planning.js';
import type { PlanTasksOptions } from '../scan/planning/task-groups.js';
import type {
  SnapshotFileDiff,
  SnapshotFileDiffOptions,
} from '../scan/snapshot-file-diff.js';
import type {
  DistinctValueStatisticsOptions,
  ReadTableStatisticsOptions,
} from '../metrics/table-statistics.js';

export const metadataState = Symbol('metadataState');

export class IcebergTable<Location extends string | undefined = string> {
  readonly exactColumnPredicates = true;
  private scanManifestCache: ScanManifestCache | undefined;

  protected constructor(
    protected readonly io: FileIO,
    private readonly state: TableMetadata,
    readonly metadataLocation: Location,
  ) {
    if (isLocalFileIO(io)) {
      registerLocalScanManifestCache(state);
    } else {
      registerRemoteManifestListCache(io, state);
    }
  }

  static fromMetadataJson<Location extends string | undefined>(
    input: string | Uint8Array,
    location: Location,
    io: FileIO = localFileIO,
    options?: ParseMetadataOptions,
  ): IcebergTable<Location> {
    return new IcebergTable(io, parseMetadata(input, options), location);
  }

  static async fromMetadata(
    location: string,
    io: FileIO = localFileIO,
    options?: ParseMetadataOptions,
  ): Promise<IcebergTable> {
    const read = io.read;
    if (!isBuiltInLocalRead(io, read)) {
      return new IcebergTable(
        io, parseMetadata(await read.call(io, location), options), location,
      );
    }
    const { readTableMetadata } = await import('./local/metadata-cache.js');
    return new IcebergTable(
      io,
      await readTableMetadata(io, location, options),
      location,
    );
  }

  get metadata(): TableMetadata {
    return structuredClone(this.state);
  }
  get schema(): Schema {
    return structuredClone(schemaFor(this.state));
  }
  protected get [metadataState](): TableMetadata {
    return this.state;
  }

  protected rememberCommittedManifestList(
    snapshotId: bigint,
    manifests: ManifestFile[],
    bytes: number,
  ): void {
    if (!isBuiltInLocalRead(this.io, this.io.read)) {
      return;
    }
    const snapshot = this.state.snapshots?.findLast(
      (item) => item['snapshot-id'] === snapshotId,
    );
    if (snapshot && snapshot['key-id'] === undefined) {
      const cache = (this.scanManifestCache ??= scanManifestCacheFor(
        this.state,
      ));
      cache?.rememberList(snapshot, manifests, bytes);
    }
  }

  async planFiles(options?: PlanOptions): Promise<FileScanTask[]> {
    const { planFiles } = await import('../scan/planning/file-plans.js');
    return planFiles(this.io, this.state, options);
  }

  async planCompaction(
    options?: CompactionPlanOptions,
  ): Promise<CompactionPlan> {
    const { planCompaction } = await import('../maintenance/compact.js');
    return planCompaction(this.io, this.state, options);
  }

  async planTasks(options?: PlanTasksOptions): Promise<FileScanTask[][]> {
    const { planTasks } = await import('../scan/planning/task-groups.js');
    return planTasks(this.io, this.state, options);
  }

  private needsScanCancellation(options: ScanOptions): boolean {
    return scanNeedsCancellation(options) ||
      prefersRangeReadAhead(this.io, this.state.location);
  }

  iterateTaskGroups(
    options: PlanTasksOptions = {},
  ): AsyncGenerator<FileScanTask[], void, unknown> {
    return deferredRead(options, async (settings) =>
      (await import('../scan/planning/task-groups.js')).iterateTaskGroups(
        this.io,
        this.state,
        settings,
      ),
    );
  }

  scan(
    options: ScanOptions = {},
    tasks?: readonly FileScanTask[],
  ): AsyncGenerator<Record<string, unknown>, unknown, unknown> {
    return deferredRead(
      options,
      async (settings) =>
        (await import('../scan/index.js')).scanRows(
          this.io,
          this.state,
          settings,
          tasks,
        ),
      this.needsScanCancellation(options),
    );
  }

  scanRowBatches(
    options: RowBatchScanOptions = {},
    tasks?: readonly FileScanTask[],
  ): AsyncGenerator<Record<string, unknown>[], void, unknown> {
    return deferredRead(
      options,
      async (settings) =>
        (await import('../scan/index.js')).scanRowBatches(
          this.io,
          this.state,
          settings,
          tasks,
        ),
      this.needsScanCancellation(options),
    );
  }

  scanColumns(
    options: ColumnScanOptions = {},
    tasks?: readonly FileScanTask[],
  ): AsyncGenerator<ColumnBatch, void, unknown> {
    return deferredRead(
      options,
      async (settings) =>
        (await import('../scan/index.js')).scanColumns(
          this.io,
          this.state,
          settings,
          tasks,
        ),
      this.needsScanCancellation(options),
    );
  }

  async runLocalColumnPartitions<Result>(
    options: ColumnScanOptions,
    program: URL,
    input: unknown,
    observers?: ColumnPartitionObservers,
  ): Promise<readonly Result[] | undefined> {
    const location = this.metadataLocation;
    if (!location || !isBuiltInLocalRead(this.io, this.io.read)) {
      return;
    }
    const { runLocalColumnPartitions } =
      await import('../scan/column-partitions.js');
    return runLocalColumnPartitions<Result>(
      this, location, options, program, input, observers,
    );
  }

  /** @internal */
  [tableScanOutput]<T>(
    options: ColumnScanOptions,
    output: ColumnOutput<T>,
    tasks?: readonly FileScanTask[],
  ): AsyncGenerator<T, void, unknown> {
    return deferredRead(options, async (settings) =>
      (await import('../scan/column-output.js')).scanWithColumnOutput(
        this.io,
        this.state,
        settings,
        output,
        tasks,
      ),
    );
  }

  countRows(options?: CountRowsOptions): Promise<bigint> {
    if (options === undefined) {
      const cache = (this.scanManifestCache ??= scanManifestCacheFor(
        this.state,
      ));
      const cached = cache?.currentRowCount();
      if (cached && isBuiltInLocalRead(this.io, this.io.read)) {
        return cached;
      }
    }
    return import('../scan/index.js').then(({ countRows }) =>
      countRows(this.io, this.state, options),
    );
  }

  async aggregate(
    requests: readonly ScanAggregate[],
    options?: CountRowsOptions,
  ): Promise<ScanAggregateValue[]> {
    const { aggregateRows } = await import('../scan/aggregates.js');
    return aggregateRows(this.io, this.state, requests, options);
  }

  async describeDataFile(
    path: string,
    options?: DescribeDataFileOptions,
  ): Promise<DataFileDescriptor> {
    const { describeDataFile } = await import('../write/append/inspect.js');
    return describeDataFile(this.io, this.state, path, options);
  }

  async planAppendFiles(
    options?: IncrementalAppendPlanOptions,
  ): Promise<FileScanTask[]> {
    const { planAppendFiles } = await import('../scan/incremental.js');
    return planAppendFiles(this.io, this.state, options);
  }

  scanAppends(
    options: IncrementalAppendScanOptions = {},
  ): AsyncGenerator<Record<string, unknown>, unknown, unknown> {
    return deferredRead(options, async (settings) =>
      (await import('../scan/incremental.js')).scanAppends(
        this.io,
        this.state,
        settings,
      ),
    );
  }

  scanChanges(
    options: ChangelogScanOptions = {},
  ): AsyncGenerator<ChangelogEntry, void, unknown> {
    return deferredRead(options, async (settings) =>
      (await import('../scan/changelog.js')).scanChanges(
        this.io,
        this.state,
        settings,
      ),
    );
  }

  async diffSnapshotFiles(
    from: LongLike,
    to: LongLike,
    options?: SnapshotFileDiffOptions,
  ): Promise<SnapshotFileDiff> {
    const { diffSnapshotFiles } = await import('../scan/snapshot-file-diff.js');
    return diffSnapshotFiles(this.io, this.state, from, to, options);
  }

  scanMetadata<K extends MetadataTableType>(
    type: K,
    options: MetadataScanOptions = {},
  ): AsyncGenerator<MetadataTableRows[K], void, unknown> {
    return deferredRead(options, async (settings) =>
      (await import('../metadata-tables/index.js')).scanMetadata(
        this.io,
        this.state,
        this.metadataLocation,
        type,
        settings,
      ),
    );
  }

  async readPartitionStatistics(
    options: ReadPartitionStatisticsOptions = {},
  ): Promise<PartitionStatistics[]> {
    const { readPartitionStatistics } =
      await import('../partition-statistics/index.js');
    return readPartitionStatistics(this.io, this.state, options);
  }

  scanPartitionStatistics(
    options: PartitionStatisticsScanOptions = {},
  ): AsyncGenerator<Record<string, unknown>, void, unknown> {
    return deferredRead(options, async (settings) => {
      const { scanPartitionStatistics } =
        await import('../partition-statistics/index.js');
      return scanPartitionStatistics(this.io, this.state, settings);
    });
  }

  async computePartitionStatistics(
    options: ComputePartitionStatisticsOptions = {},
  ): Promise<PartitionStatistics[]> {
    const { computePartitionStatistics } =
      await import('../partition-statistics/index.js');
    return computePartitionStatistics(this.io, this.state, options);
  }

  async readTableStatistics(
    options: ReadTableStatisticsOptions = {},
  ): Promise<PuffinFile | undefined> {
    const { readTableStatistics } =
      await import('../metrics/table-statistics.js');
    return readTableStatistics(this.io, this.state, options);
  }

  async computeDistinctValueStatistics(
    fieldIds: readonly number[],
    options: DistinctValueStatisticsOptions = {},
  ): Promise<PuffinBlob[]> {
    const { computeDistinctValueStatistics } =
      await import('../metrics/table-statistics.js');
    return computeDistinctValueStatistics(
      this.io,
      this.state,
      fieldIds,
      options,
    );
  }
}
