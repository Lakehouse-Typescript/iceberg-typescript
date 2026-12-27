import {
  hasLegacySpecs, recoverLegacyScanSpecs,
} from '../../manifests/legacy-specs.js';
import { ManifestContent } from '../../manifests/wire.js';
import type { FileIO } from '../../io/files/file-io.js';
import type {
  TableMetadata,
  Schema,
  PartitionSpec,
  Snapshot,
} from '../../metadata/index.js';
import { selectSnapshot, schemaFor, specsFor } from '../../metadata/index.js';
import { fileTaskProjection } from '../output/plan.js';
import type {
  ContentFileDescriptor,
  LoadedManifest,
  ManifestFile,
} from '../../manifests/index.js';
import { scanRangeCacheKey } from './filter-key.js';
import { readSignalSource } from '../../io/files/file-io.js';
import { withReadBudget } from '../../io/read/budget.js';
import { isBuiltInLocalRead } from '../../io/local/file-io.js';
import { trackScanPlan } from '../metadata/metrics.js';
import { dataPlanningPredicate, resolveScanMetadataColumns }
  from '../metadata/columns.js';
import { bindScanTasks, scanTaskContext } from '../tasks/context.js';
import { readManifestBatches } from '../../manifests/read-batches.js';
import type {
  PlanOptions,
  FileScanTask,
  ManifestPlanCounts,
  ScanTaskContext,
} from './plan-types.js';
import { scanSchema, sourceTypeChangesForPlan } from './scan-schema.js';
import { planIdentityRange } from './identity-range.js';
import { planSnapshotFiles } from './snapshot-plan.js';
import type { ScanTaskPlan } from '../tasks/types.js';
import type {
  ManifestCapture,
  LoadedPlanningManifest,
} from './manifest-readers.js';
import {
  prepareManifestPlanning,
  liveManifestFiles,
  taskWithDeletes,
} from './manifest-read-plan.js';

export async function planFiles(
  io: FileIO,
  metadata: TableMetadata,
  options: PlanOptions = {},
): Promise<FileScanTask[]> {
  if (hasLegacySpecs(metadata)) {
    metadata = await recoverLegacyScanSpecs(io, metadata, options);
  }
  const {
    snapshot, context, schema, planning, sourceTypeChanges, project, identity,
  } = await prepareFilePlan(io, metadata, options);
  if (!snapshot) {
    return bindScanTasks([], context);
  }
  const scanContext = options.where ? undefined : context;
  const tasks = await planSnapshotFiles(
    io,
    metadata,
    snapshot,
    schema,
    planning,
    undefined,
    undefined,
    undefined,
    {
      project, sourceTypeChanges, ...(scanContext && { scanContext }),
      ...(identity && { pruning: identity.pruning }),
    },
  );
  return scanContext ? tasks : bindScanTasks(tasks, context);
}

async function prepareFilePlan(
  io: FileIO,
  metadata: TableMetadata,
  options: PlanOptions,
) {
  const snapshot = selectSnapshot(metadata, options);
  const schema = snapshot
    ? scanSchema(metadata, snapshot, options)
    : schemaFor(metadata);
  const context = scanTaskContext(metadata, snapshot, options);
  const { where, caseSensitive, functions } = options;
  const data = dataPlanningPredicate(schema, where, caseSensitive);
  const hasMetadata = data !== where;
  // Only data terms may prune files. Evaluate the complete predicate once
  // positions, lineage and deletion status are available for each row.
  if (where && (hasMetadata || !snapshot)) {
    const columns = hasMetadata && await resolveScanMetadataColumns(
      io, metadata, schema, options, snapshot,
    );
    const { bindScanPredicate } = await import('../../predicate/index.js');
    bindScanPredicate(
      columns ? columns.schema : schema, where, false, caseSensitive, functions,
    );
  }
  const sourceTypeChanges = sourceTypeChangesForPlan(metadata, schema);
  const specs = specsFor(metadata);
  const identity = snapshot && where && !hasMetadata &&
    specs[0]?.fields[0]?.transform === 'identity'
    ? planIdentityRange(metadata, schema, specs, options, sourceTypeChanges)
    : undefined;
  const residual = hasMetadata ? () => where : identity?.residual;
  const project = await fileTaskProjection(
    schema,
    specs,
    where && !options.ignoreResiduals && !residual
      ? sourceTypeChanges() : new Set<number>(),
    options,
    residual,
  );
  return {
    snapshot, schema, sourceTypeChanges, project, identity,
    planning: hasMetadata ? { ...options, where: data } : options,
    context: hasMetadata && !options.ignoreResiduals
      ? { ...context, metadataFilter: true } satisfies ScanTaskContext
      : context,
  };
}

/** Retains original manifest entries and their layouts for a removal commit. */
export async function planFilesWithManifests(
  io: FileIO,
  metadata: TableMetadata,
  options: PlanOptions,
  targets?:
    | ReadonlySet<string>
    | ((file: ContentFileDescriptor, spec: PartitionSpec) => boolean),
): Promise<{
  tasks: FileScanTask[];
  prior: ManifestFile[];
  loaded: Map<string, LoadedManifest>;
}> {
  if (hasLegacySpecs(metadata)) {
    metadata = await recoverLegacyScanSpecs(io, metadata, options);
  }
  const capture: ManifestCapture = {
    removedPaths: typeof targets === 'function' ? undefined : targets,
    ...(typeof targets === 'function' && { removesDataFile: targets }),
    prior: [],
    loaded: new Map<string, LoadedManifest>(),
  };
  const snapshot = selectSnapshot(metadata, options);
  const tasks = snapshot
    ? await planSnapshotFiles(
        io,
        metadata,
        snapshot,
        scanSchema(metadata, snapshot, options),
        options,
        undefined,
        undefined,
        capture,
      )
    : [];
  return { tasks, prior: capture.prior, loaded: capture.loaded };
}

function readPlanFilter(io: FileIO, options: PlanOptions): string | undefined {
  const { where } = options;
  if (where) {
    const source = readSignalSource(io);
    if (isBuiltInLocalRead(source, source.read)) {
      return scanRangeCacheKey(where, options);
    }
  }
}

/** Internal scans can limit metric maps to the fields used in planning. */
export function planSnapshotReadFiles(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: Snapshot,
  schema: Schema,
  options: PlanOptions,
  counts?: ManifestPlanCounts,
  addCount?: (rows: bigint) => void,
): Promise<FileScanTask[]> {
  return planSnapshotFiles(
    io,
    metadata,
    snapshot,
    schema,
    options,
    counts,
    addCount,
    undefined,
    { scanProjection: true, readFilter: readPlanFilter(io, options) },
  );
}

export function planSnapshotReadStream(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: Snapshot,
  schema: Schema,
  options: PlanOptions,
  limited: boolean,
): Promise<ScanTaskPlan<FileScanTask>> {
  return planSnapshotFiles(
    io, metadata, snapshot, schema, options,
    undefined, undefined, undefined,
    {
      scanProjection: true,
      readFilter: readPlanFilter(io, options),
      stream: limited ? 'limited' : 'full',
    },
  );
}

export async function* iterateFileTaskBatches(
  io: FileIO,
  metadata: TableMetadata,
  options: PlanOptions,
): AsyncGenerator<Iterable<FileScanTask, unknown, unknown>, void, unknown> {
  if (hasLegacySpecs(metadata)) {
    metadata = await recoverLegacyScanSpecs(io, metadata, options);
  }
  io = withReadBudget(io, options.readLimits?.inFlightReadBytes);
  const {
    snapshot, context, schema, planning, sourceTypeChanges, project, identity,
  } = await prepareFilePlan(io, metadata, options);
  if (!snapshot) {
    return;
  }
  const report =
    options.metricsReporter &&
    trackScanPlan(
      io,
      metadata,
      snapshot,
      schema,
      options.metricsReporter,
      options,
    );
  const { manifests, pruning, index } = await prepareManifestPlanning(
    io,
    metadata,
    snapshot,
    schema,
    planning,
    { counts: report?.counts, sourceTypeChanges, pruning: identity?.pruning },
  );
  const deleteKeys = new Set<string>();
  for await (const loaded of readManifestBatches(
    io,
    manifests.filter(
      (manifest) => manifest.content === ManifestContent.Deletes,
    ),
  )) {
    for (const item of liveManifestFiles(loaded, deleteKeys)) {
      index?.add(item);
    }
  }
  const equality = index?.prepareEquality();
  if (equality) {
    await equality;
  }
  const dataKeys = new Set<string>();
  function* tasks(
    loaded: LoadedPlanningManifest,
  ): Iterable<FileScanTask, void, unknown> {
    for (const item of liveManifestFiles(
      loaded,
      dataKeys,
      pruning,
      report?.counts,
    )) {
      const task = taskWithDeletes(item, index);
      report?.add(task);
      const projected = project(task, loaded.statsReady);
      projected.scanContext = context;
      yield projected;
    }
  }
  for await (const loaded of readManifestBatches(
    io,
    manifests.filter((manifest) => manifest.content === ManifestContent.Data),
  )) {
    yield tasks(loaded);
  }
  report?.finish();
}
