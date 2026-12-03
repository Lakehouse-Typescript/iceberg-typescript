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
import type { Predicate } from '../../predicate/index.js';
import { readSignalSource } from '../../io/files/file-io.js';
import { withReadBudget } from '../../io/read/budget.js';
import { isBuiltInLocalRead } from '../../io/local/file-io.js';
import { trackScanPlan } from '../metadata/metrics.js';
import { bindScanTasks, scanTaskContext } from '../tasks/context.js';
import { readManifestBatches } from '../../manifests/read-batches.js';
import type {
  PlanOptions,
  FileScanTask,
  ManifestPlanCounts,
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
  const snapshot = selectSnapshot(metadata, options);
  const context = scanTaskContext(metadata, snapshot, options);
  const schema = snapshot
    ? scanSchema(metadata, snapshot, options)
    : schemaFor(metadata);
  const sourceTypeChanges = sourceTypeChangesForPlan(metadata, schema);
  const specs = specsFor(metadata);
  const version = metadata['format-version'];
  const identity = snapshot && options.where &&
    (version === 2 || version === 3) &&
    specs[0]?.fields[0]?.transform === 'identity'
    ? planIdentityRange(
        metadata, schema, specs, options, sourceTypeChanges,
      )
    : undefined;
  const project = await outputProjection(
    specs, schema, options, sourceTypeChanges, identity?.residual,
  );
  if (!snapshot) {
    if (options.where) {
      const { bindScanPredicate } = await import('../../predicate/index.js');
      bindScanPredicate(
        schema,
        options.where,
        false,
        options.caseSensitive,
        options.functions,
      );
    }
    return bindScanTasks([], context);
  }
  const scanContext = options.where ? undefined : context;
  const tasks = await planSnapshotFiles(
    io,
    metadata,
    snapshot,
    schema,
    options,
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

function outputProjection(
  specs: readonly PartitionSpec[],
  schema: Schema,
  options: PlanOptions,
  sourceTypeChanges: () => ReadonlySet<number>,
  partitionResidual?: (task: FileScanTask) => PlanOptions['where'],
) {
  return fileTaskProjection(
    schema,
    specs,
    options.where && !options.ignoreResiduals && !partitionResidual
      ? sourceTypeChanges()
      : new Set<number>(),
    options,
    partitionResidual,
  );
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

function directReadPlanTerm(
  term: Predicate,
): term is Extract<Predicate, { value: unknown }> {
  return (
    'column' in term &&
    typeof term.column === 'string' &&
    term.transform === undefined &&
    'value' in term &&
    typeof term.value === 'number' &&
    Number.isSafeInteger(term.value)
  );
}

function readPlanFilter(io: FileIO, options: PlanOptions): string | undefined {
  const where = options.where;
  if (!where || options.functions || options.metricsReporter) {
    return;
  }
  const source = readSignalSource(io);
  if (!isBuiltInLocalRead(source, source.read)) {
    return;
  }
  const terms = where.op === 'and' ? where.predicates : [where];
  if (terms.length <= 2 && terms.every(directReadPlanTerm)) {
    return JSON.stringify([
      options.caseSensitive !== false,
      terms.map((term) => [term.op, term.column, term.value]),
    ]);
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
  const snapshot = selectSnapshot(metadata, options);
  const schema = snapshot
    ? scanSchema(metadata, snapshot, options)
    : schemaFor(metadata);
  const sourceTypeChanges = sourceTypeChangesForPlan(metadata, schema);
  const project = await outputProjection(
    specsFor(metadata), schema, options, sourceTypeChanges,
  );
  if (!snapshot) {
    if (options.where) {
      const { bindScanPredicate } = await import('../../predicate/index.js');
      bindScanPredicate(
        schema,
        options.where,
        false,
        options.caseSensitive,
        options.functions,
      );
    }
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
    options,
    { counts: report?.counts, sourceTypeChanges },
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
      yield project(task, loaded.statsReady);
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
