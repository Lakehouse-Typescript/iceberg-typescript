import { captureReadLimits } from '../io/read/limits.js';
import { tableScanOutput } from '../scan/output/table.js';
import type { ColumnOutput, LazyColumnOutput } from '../scan/output/table.js';
import { IcebergError } from '../errors.js';
import { IcebergTableScan } from '../scan/builder.js';
import { copyScanOptions } from '../scan/copy-options.js';
import type {
  DataFileDescriptor,
  DescribeDataFileOptions,
} from '../write/append/index.js';
import type {
  ChangelogEntry,
  ChangelogScanOptions,
} from '../scan/changes/changelog.js';
import type {
  CompactionGroupOptions,
  CompactionGroupResult,
  CompactionPlan,
  CompactionPlanOptions,
} from '../maintenance/compaction/index.js';
import { deferredRead, yieldToIO, type FileIO } from '../io/files/file-io.js';
import type {
  IncrementalAppendPlanOptions,
  IncrementalAppendScanOptions,
} from '../scan/changes/incremental.js';
import {
  isBuiltInLocalRead, isLocalFileIO, localFileIO,
} from '../io/local/file-io.js';
import type { ManifestFile } from '../manifests/index.js';
import {
  freezeOwnedSnapshot,
  frozenSnapshot,
} from '../metadata/snapshot/frozen.js';
import {
  currentPartitionSpec,
  currentSnapshot,
  tableLocation,
  tableProperties,
  tableRefs,
  tableUuid,
} from './metadata-accessors.js';
import { isValidatedTableMetadata } from './validated-metadata.js';
import {
  parseMetadata, schemaFor, type LongLike, type DeepReadonly,
  type ParseMetadataOptions, type Schema, type TableMetadata,
  type ValidatedTableMetadata,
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
import type { ScanAggregate, ScanAggregateResults }
  from '../scan/aggregates.js';
import {
  registerLocalScanManifestCache, scanManifestCacheFor, type ScanManifestCache,
} from '../scan/metadata/manifest-cache.js';
import { openRemoteManifestList, registerRemoteManifestListCache }
  from '../scan/planning/manifest-list-cache.js';
import {
  prefersRangeReadAhead, scanNeedsCancellation,
} from '../scan/planning/options.js';
import type {
  ColumnPartitionObservers,
  ColumnScanOptions,
  CountRowsOptions,
  RowBatchScanOptions,
  ScanScheduling,
  ScanOptions,
} from '../scan/planning/options.js';
import type { ColumnBatch } from '../scan/output/index.js';
import type { Row, RowBatchStream, RowStream } from '../rows/index.js';
import type { FileScanTask, PlanOptions } from '../scan/planning/index.js';
import type { PlanTasksOptions } from '../scan/planning/task-groups.js';
import type {
  SnapshotFileDiff,
  SnapshotFileDiffOptions,
} from '../scan/changes/snapshot-diff.js';
import type {
  DistinctValueStatisticsOptions,
  ReadTableStatisticsOptions,
} from '../metrics/table-statistics.js';

export const metadataState = Symbol('metadataState');

/** Immutable view of an Iceberg table and its current metadata. */
export class IcebergTable<Location extends string | undefined = string> {
  /** @internal */
  readonly exactColumnPredicates = true;
  private scanManifestCache: ScanManifestCache | undefined;
  private readonly metadataSnapshot: DeepReadonly<ValidatedTableMetadata>;
  private readonly schemaSnapshot: DeepReadonly<Schema>;

  protected constructor(
    protected readonly io: FileIO,
    private readonly state: TableMetadata,
    readonly metadataLocation: Location,
    ownedState = false,
  ) {
    if (!isValidatedTableMetadata(state)) {
      throw new IcebergError(
        'INVALID_METADATA', 'Table metadata must be validated before use',
      );
    }
    const validated = state;
    this.metadataSnapshot = ownedState
      ? freezeOwnedSnapshot(validated)
      : frozenSnapshot(validated);
    const schema = schemaFor(this.metadataSnapshot);
    this.schemaSnapshot = Object.isFrozen(schema)
      ? schema
      : frozenSnapshot(schema);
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
    return new IcebergTable(
      io, parseMetadata(input, options), location, true,
    );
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
      true,
    );
  }

  /** Cached metadata snapshot. Clone it before making edits. */
  get metadata(): DeepReadonly<ValidatedTableMetadata> {
    return this.metadataSnapshot;
  }
  /** Cached schema snapshot. Clone it before making edits. */
  get schema(): DeepReadonly<Schema> {
    return this.schemaSnapshot;
  }
  currentSnapshot(): ReturnType<typeof currentSnapshot> {
    return currentSnapshot(this.metadataSnapshot);
  }
  spec(): ReturnType<typeof currentPartitionSpec> {
    return currentPartitionSpec(this.metadataSnapshot);
  }
  properties(): Readonly<Record<string, string>> {
    return tableProperties(this.metadataSnapshot);
  }
  location(): string {
    return tableLocation(this.metadataSnapshot);
  }
  uuid(): string | undefined {
    return tableUuid(this.metadataSnapshot);
  }
  refs(): ReturnType<typeof tableRefs> {
    return tableRefs(this.metadataSnapshot);
  }
  /** @internal */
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
    if (!snapshot || snapshot['key-id'] !== undefined ||
      snapshot['encrypted-key-metadata'] !== undefined) {
      return;
    }
    const cache = (this.scanManifestCache ??= scanManifestCacheFor(this.state));
    cache?.rememberList(snapshot, manifests, bytes);
  }

  async planFiles(input: PlanOptions = {}): Promise<FileScanTask[]> {
    const options = copyScanOptions(input);
    const opening = openRemoteManifestList(this.io, this.state, options);
    try {
      if (opening) {
        await yieldToIO();
      }
      const { planFiles } = await import('../scan/planning/file-plans.js');
      return await planFiles(opening?.io ?? this.io, this.state, options);
    } finally {
      opening?.controller.abort();
    }
  }

  /** @internal REST plans need the full size of each shared Puffin file. */
  async puffinFileSize(
    path: string, signal: AbortSignal,
  ): Promise<bigint | undefined> {
    return this.io.size?.(path, signal);
  }

  async planCompaction(
    options?: CompactionPlanOptions,
  ): Promise<CompactionPlan> {
    const { planCompaction } = await import(
      '../maintenance/compaction/index.js'
    );
    return planCompaction(this.io, this.state, options, this.metadataLocation);
  }

  async executeCompactionGroup(
    plan: CompactionPlan,
    groupId: number,
    options?: CompactionGroupOptions,
  ): Promise<CompactionGroupResult> {
    return (await import('../maintenance/compaction/execution.js'))
      .executeCompactionGroup(
        this.io, this.state, this.metadataLocation, plan, groupId, options,
      );
  }

  async planTasks(input: PlanTasksOptions = {}): Promise<FileScanTask[][]> {
    const options = copyScanOptions(input);
    const { planTasks } = await import('../scan/planning/task-groups.js');
    return planTasks(this.io, this.state, options);
  }

  private needsScanCancellation(options: ScanScheduling): boolean {
    return scanNeedsCancellation(options) ||
      prefersRangeReadAhead(this.io, this.state.location);
  }

  iterateTaskGroups(
    options: PlanTasksOptions = {},
  ): AsyncGenerator<FileScanTask[], void, unknown> {
    return deferredRead(copyScanOptions(options), async (settings) =>
      (await import('../scan/planning/task-groups.js')).iterateTaskGroups(
        this.io,
        this.state,
        settings,
      ),
    );
  }

  scan(
    options: ColumnScanOptions = {},
    tasks?: readonly FileScanTask[],
  ): IcebergTableScan<Row, ColumnScanOptions, Row> {
    return new IcebergTableScan({
      rows: <TOutput extends object = Row>(
        settings: ColumnScanOptions,
      ) =>
        this.scanRows<Row, TOutput>(settings, tasks),
      rowBatches: <TOutput extends object = Row>(
        settings: ColumnScanOptions,
      ) =>
        this.scanRowsBatched<TOutput>(settings, tasks),
      columns: (settings) => this.scanColumns(settings, tasks),
      planFiles: (settings) => this.planFiles(settings),
      planTasks: (settings) => this.planTasks(settings),
    }, options);
  }

  private scanRows<
    TRow extends object = Row,
    TOutput extends object = TRow,
  >(
    options: ScanOptions<TRow> = {},
    tasks?: readonly FileScanTask[],
  ): RowStream<TOutput> {
    return deferredRead(
      options,
      async (settings) =>
        (await import('../scan/index.js')).scanRows<TRow, TOutput>(
          this.io, this.state, settings, tasks,
        ),
      this.needsScanCancellation(options),
    );
  }

  scanRowBatches(
    options: RowBatchScanOptions = {},
    tasks?: readonly FileScanTask[],
  ): RowBatchStream {
    return this.scanRowsBatched<Row>(copyScanOptions(options), tasks);
  }

  private scanRowsBatched<TOutput extends object>(
    options: RowBatchScanOptions,
    tasks?: readonly FileScanTask[],
  ): RowBatchStream<TOutput> {
    return deferredRead(
      options,
      async (settings) =>
        (await import('../scan/index.js')).scanRowBatches<Row, TOutput>(
          this.io, this.state, settings, tasks,
        ),
      this.needsScanCancellation(options),
    );
  }

  scanColumns(
    options: ColumnScanOptions = {},
    tasks?: readonly FileScanTask[],
  ): AsyncGenerator<ColumnBatch, void, unknown> {
    return deferredRead(
      copyScanOptions(options),
      async (settings) =>
        (await import('../scan/index.js')).scanColumns<Row>(
          this.io, this.state, settings, tasks,
        ),
      this.needsScanCancellation(options),
    );
  }

  /** @internal */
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
      await import('../scan/output/partitions.js');
    return runLocalColumnPartitions<Result>(
      this, location, options, program, input, observers,
    );
  }

  /** @internal */
  [tableScanOutput]<T>(
    options: ColumnScanOptions,
    output: ColumnOutput<T> | LazyColumnOutput<T>,
    tasks?: readonly FileScanTask[],
  ): AsyncGenerator<T, void, unknown> {
    return deferredRead(copyScanOptions(options), async (settings) => {
      const opening =
        typeof output !== 'function' && tasks === undefined
        ? openRemoteManifestList(this.io, this.state, settings)
        : undefined;
      // The local scan module and output codec can load together.
      const outputLoading = typeof output !== 'function' &&
        isBuiltInLocalRead(this.io, this.io.read) ? output.load() : undefined;
      void outputLoading?.catch(() => {});
      try {
        if (opening) {
          await yieldToIO();
        }
        const { scanWithColumnOutput } =
          await import('../scan/output/columns.js');
        const scan = scanWithColumnOutput(
          opening?.io ?? this.io, this.state, settings,
          outputLoading ? { load: () => outputLoading } : output, tasks,
        );
        if (opening) {
          return (async function* () {
            try {
              yield* scan;
            } finally {
              opening.controller.abort();
            }
          })();
        }
        return scan;
      } catch (error) {
        opening?.controller.abort(error);
        throw error;
      }
    });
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
    return this.countWithOptions(options);
  }

  private async countWithOptions(options: CountRowsOptions = {}) {
    const settings = copyScanOptions(options);
    const { countRows } = await import('../scan/index.js');
    return countRows(this.io, this.state, settings);
  }

  /** Compute exact aggregates in request order over the selected snapshot. */
  async aggregate<const Requests extends readonly ScanAggregate[]>(
    requests: Requests,
    options: CountRowsOptions = {},
  ): Promise<ScanAggregateResults<Requests>> {
    const settings = copyScanOptions(options);
    const selection = structuredClone(requests);
    const { aggregateRows } = await import('../scan/aggregates.js');
    return aggregateRows(this.io, this.state, selection, settings);
  }

  async describeDataFile(
    path: string,
    options?: DescribeDataFileOptions,
  ): Promise<DataFileDescriptor> {
    const { describeDataFile } = await import('../write/append/inspect.js');
    return describeDataFile(this.io, this.state, path, options);
  }

  async planAppendFiles(
    options: IncrementalAppendPlanOptions = {},
  ): Promise<FileScanTask[]> {
    const settings = copyScanOptions(options);
    const { planAppendFiles } = await import('../scan/changes/incremental.js');
    return planAppendFiles(this.io, this.state, settings);
  }

  scanAppends(
    options: IncrementalAppendScanOptions = {},
  ): RowStream {
    return deferredRead(copyScanOptions(options), async (settings) =>
      (await import('../scan/changes/incremental.js')).scanAppends<Row>(
        this.io, this.state, settings,
      ),
    );
  }

  scanChanges(
    options: ChangelogScanOptions = {},
  ): AsyncGenerator<ChangelogEntry, void, unknown> {
    return deferredRead(copyScanOptions(options), async (settings) =>
      (await import('../scan/changes/changelog.js')).scanChanges(
        this.io, this.state, settings,
      ),
    );
  }

  async diffSnapshotFiles(
    from: LongLike,
    to: LongLike,
    options?: SnapshotFileDiffOptions,
  ): Promise<SnapshotFileDiff> {
    const { diffSnapshotFiles } = await import(
      '../scan/changes/snapshot-diff.js'
    );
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
  ): RowStream<Row, void> {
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
    options = captureReadLimits(options);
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
