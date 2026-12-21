import { ManifestContent } from '../../manifests/wire.js';
import type { FileTaskProjection } from '../output/plan.js';
import type { FileIO } from '../../io/files/file-io.js';
import { readSignalSource } from '../../io/files/file-io.js';
import { withReadBudget } from '../../io/read/budget.js';
import { isBuiltInLocalRead } from '../../io/local/file-io.js';
import type { TableMetadata, Snapshot, Schema } from '../../metadata/index.js';
import { trackScanPlan } from '../metadata/metrics.js';
import { scanManifestCacheFor } from '../metadata/manifest-cache.js';
import { hasAvroReadLimits } from '../../io/read/limits.js';
import { FileContent, manifestKey } from '../../manifests/model.js';
import { readManifestBatches } from '../../manifests/read-batches.js';
import type {
  PlanOptions,
  ManifestPlanCounts,
  FileScanTask,
  PlannedFile,
  ScanTaskContext,
} from './plan-types.js';
import type {
  ManifestCapture,
  LoadedPlanningManifest,
} from './manifest-readers.js';
import {
  planningManifestList,
  prepareManifestPlanning,
  liveManifestFiles,
  manifestEntryPlanner,
  taskWithDeletes,
  addColocatedDeletion,
} from './manifest-read-plan.js';
import { toBoundScanTask, toPlannedFile } from './planned-file.js';
import { bindScanTasks } from '../tasks/context.js';
import { rememberManifestListCount } from './manifest-row-counts.js';
import type { ScanTaskPlan } from '../tasks/types.js';
import { prefersRangeReadAhead } from './options.js';
import type { manifestFilters } from './manifest-filters.js';

interface SnapshotPlanExecution {
  scanProjection?: boolean;
  readFilter?: string | undefined;
  project?: FileTaskProjection;
  sourceTypeChanges?: () => ReadonlySet<number>;
  scanContext?: ScanTaskContext;
  pruning?: ReturnType<typeof manifestFilters>;
}

interface LocalPlanManifestReadAhead {
  scanProjection: boolean;
  capture: ManifestCapture | undefined;
  manifestCount: number;
}

const remoteManifestReaders = 24;
const remotePlanningReaders = 40;
const localPlanningManifestReaders = 32;

export function planSnapshotFiles(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: Snapshot,
  schema: Schema,
  options: PlanOptions,
  counts?: ManifestPlanCounts,
  addCount?: (rows: bigint) => void,
  capture?: ManifestCapture,
  execution?: SnapshotPlanExecution & { stream?: undefined },
): Promise<FileScanTask[]>;
export function planSnapshotFiles(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: Snapshot,
  schema: Schema,
  options: PlanOptions,
  counts: ManifestPlanCounts | undefined,
  addCount: ((rows: bigint) => void) | undefined,
  capture: undefined,
  execution: SnapshotPlanExecution & { stream: 'full' | 'limited' },
): Promise<ScanTaskPlan<FileScanTask>>;
export async function planSnapshotFiles(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: Snapshot,
  schema: Schema,
  options: PlanOptions,
  counts?: ManifestPlanCounts,
  addCount?: (rows: bigint) => void,
  capture?: ManifestCapture,
  {
    scanProjection = false, readFilter, project, sourceTypeChanges,
    stream, scanContext, pruning,
  }: SnapshotPlanExecution & { stream?: 'full' | 'limited' | undefined } = {},
): Promise<ScanTaskPlan<FileScanTask>> {
  io = withReadBudget(io, options.readLimits?.inFlightReadBytes);
  const report =
    options.metricsReporter &&
    trackScanPlan(
      io,
      metadata,
      snapshot,
      schema,
      options.metricsReporter,
      options,
      counts,
    );
  counts ??= report?.counts;
  const cache = snapshotManifestCache(metadata, snapshot, options, capture);
  const cacheReadPlan = canReuseReadPlan(
    snapshot, options, scanProjection, readFilter, counts, addCount,
  );
  const readPlan =
    cacheReadPlan && cache?.readPlan(snapshot, schema, readFilter);
  if (readPlan) {
    return readPlan;
  }
  const manifestList =
    addCount && !counts && !options.verifyManifests && !options.where &&
      snapshot['manifest-list']
      ? await planningManifestList(io, metadata, snapshot, options, cache)
      : undefined;
  if (addCount && manifestList) {
    const rows = rememberManifestListCount(
      metadata,
      snapshot,
      manifestList,
      cache,
    );
    if (rows !== undefined) {
      addCount(rows);
      return [];
    }
  }
  const planning = await prepareManifestPlanning(
    io,
    metadata,
    snapshot,
    schema,
    options,
    {
      counts, manifestList, cache, capture, scanProjection, sourceTypeChanges,
      pruning, deferV4Data: stream === 'limited',
    },
  );
  if (stream && canStreamDataTasks(planning)) {
    return streamDataTasks(
      io, planning, manifestReaders(io, metadata.location, stream),
    );
  }
  const collection = collectSnapshotTasks(
    io, snapshot, planning, counts, capture, project,
    manifestReaders(io, metadata.location, undefined, {
      scanProjection, capture, manifestCount: planning.manifests.length,
    }),
    scanContext,
  );
  const { allCached, tasks } =
    collection instanceof Promise ? await collection : collection;
  if (cacheReadPlan && allCached) {
    cache?.rememberReadPlan(snapshot, schema, tasks, readFilter);
  }
  if (report) {
    tasks.forEach(report.add);
    report.finish();
  }
  return tasks;
}

function manifestReaders(
  io: FileIO, location: string, stream?: 'full' | 'limited',
  localPlan?: LocalPlanManifestReadAhead,
): number | undefined {
  if (stream === 'limited') {
    return 1;
  }
  if (prefersRangeReadAhead(io, location)) {
    return stream ? remoteManifestReaders : remotePlanningReaders;
  }
  return localPlan && localPlanManifestReadAhead(io, localPlan);
}

function localPlanManifestReadAhead(
  io: FileIO,
  { scanProjection, capture, manifestCount }: LocalPlanManifestReadAhead,
): number | undefined {
  if (scanProjection || capture || manifestCount < 64) {
    return;
  }
  const source = readSignalSource(io);
  return isBuiltInLocalRead(source, source.read)
    ? localPlanningManifestReaders : undefined;
}

function canStreamDataTasks(
  { manifests, readData }: Awaited<ReturnType<typeof prepareManifestPlanning>>,
): boolean {
  return readData !== undefined ||
    manifests.every(({ content }) => content === ManifestContent.Data);
}

async function* streamDataTasks(
  io: FileIO,
  { manifests, pruning, index, readData }: Awaited<
    ReturnType<typeof prepareManifestPlanning>
  >,
  readers: number | undefined,
): AsyncGenerator<FileScanTask, void, unknown> {
  if (index) {
    const deleteKeys = new Set<string>();
    for await (const manifest of readManifestBatches(io, manifests, readers)) {
      for (const item of liveManifestFiles(manifest, deleteKeys)) {
        index.add(item);
      }
    }
    await index.prepareEquality();
  }
  const seen = new Set<string>();
  const data = readData?.() ?? readManifestBatches(io, manifests, readers);
  for await (const manifest of data) {
    for (const item of liveManifestFiles(manifest, seen, pruning)) {
      yield taskWithDeletes(item, index);
    }
  }
}

function snapshotManifestCache(
  metadata: TableMetadata,
  snapshot: Snapshot,
  options: PlanOptions,
  capture: ManifestCapture | undefined,
) {
  return !capture && !options.verifyManifests &&
    snapshot['key-id'] === undefined &&
    snapshot['encrypted-key-metadata'] === undefined &&
    options.encryption === undefined &&
    !hasAvroReadLimits(options.readLimits)
      ? scanManifestCacheFor(metadata)
      : undefined;
}

function canReuseReadPlan(
  snapshot: Snapshot,
  options: PlanOptions,
  scanProjection: boolean,
  readFilter: string | undefined,
  counts: ManifestPlanCounts | undefined,
  addCount: ((rows: bigint) => void) | undefined,
): boolean {
  return !counts && !addCount && !options.verifyManifests &&
    !!snapshot['manifest-list'] &&
    ((scanProjection && !options.where) || readFilter !== undefined);
}

interface SnapshotTaskCollection {
  tasks: FileScanTask[];
  allCached: boolean;
}

function collectSnapshotTasks(
  io: FileIO,
  snapshot: Snapshot,
  { manifests, pruning, index }: Awaited<
    ReturnType<typeof prepareManifestPlanning>
  >,
  counts: ManifestPlanCounts | undefined,
  capture: ManifestCapture | undefined,
  project: FileTaskProjection | undefined,
  readers: number | undefined,
  scanContext: ScanTaskContext | undefined,
): SnapshotTaskCollection | Promise<SnapshotTaskCollection> {
  const hasDeletes = index !== undefined;
  const tasks: FileScanTask[] = [];
  const data: PlannedFile[] = [];
  const dataKeys = new Set<string>();
  const deleteKeys = new Set<string>();
  // A plan without a delete index contains only data manifests.
  const boundContext = index || capture ? undefined : scanContext;
  const collect = boundContext
    ? (loaded: LoadedPlanningManifest) => {
        const plan = manifestEntryPlanner(
          loaded, dataKeys,
          (entry, specId) => toBoundScanTask(entry, specId, boundContext),
          pruning, counts,
        );
        for (const entry of loaded.entries) {
          const task = plan(entry);
          if (task) {
            addColocatedDeletion(task, task.deletes);
            tasks.push(project ? project(task, loaded.statsReady) : task);
          }
        }
      }
    : collectUnbound;

  function collectUnbound(loaded: LoadedPlanningManifest) {
    const dataManifest = loaded.manifest.content === ManifestContent.Data;
    const targets = capture?.removedPaths;
    let retain = false;
    const planEntry = manifestEntryPlanner(
      loaded,
      dataManifest ? dataKeys : deleteKeys,
      toPlannedFile,
      pruning,
      counts,
    );
    for (const entry of loaded.entries) {
      const item = planEntry(entry);
      if (!item) {
        continue;
      }
      if (dataManifest) {
        if (hasDeletes) {
          data.push(item);
        } else {
          const task = taskWithDeletes(item);
          tasks.push(project ? project(task, loaded.statsReady) : task);
        }
        const removed =
          capture?.removesDataFile?.(item.file, loaded.spec) ??
          targets?.has(item.file.path);
        retain ||= removed === true;
      } else {
        index?.add(item);
        if (capture) {
          const { file } = item;
          retain ||=
            !targets ||
            (file.content === FileContent.PositionDeletes &&
              (file.referencedDataFile == null ||
                targets.has(file.referencedDataFile)));
        }
      }
    }
    if (capture) {
      if (!snapshot['manifest-list'] && !snapshot['root-manifest']) {
        capture.prior.push(loaded.manifest);
      }
      if (retain && loaded.forWrite) {
        capture.loaded.set(manifestKey(loaded.manifest), loaded.forWrite);
      }
    }
  }
  if (manifests.every((manifest) => 'cached' in manifest)) {
    for (const manifest of manifests) {
      collect(manifest.cached);
    }
    return finish(true);
  }
  return readTasks();

  async function readTasks(): Promise<SnapshotTaskCollection> {
    for await (const loaded of readManifestBatches(
      io, manifests, readers, readers === undefined ? 'batch' : 'rolling',
    )) {
      collect(loaded);
    }
    return finish(false);
  }

  function finish(allCached: boolean) {
    const equality = data.length ? index?.prepareEquality() : undefined;
    return equality
      ? equality.then(() => assignDeletes(allCached))
      : assignDeletes(allCached);
  }

  function assignDeletes(allCached: boolean): SnapshotTaskCollection {
    for (const item of data) {
      const task = taskWithDeletes(item, index);
      tasks.push(project ? project(task) : task);
    }
    if (scanContext && (!boundContext || !tasks.length)) {
      bindScanTasks(tasks, scanContext);
    }
    return { tasks, allCached };
  }
}
