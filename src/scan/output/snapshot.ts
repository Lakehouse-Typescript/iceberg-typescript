import {
  hasLegacySpecs, recoverLegacyScanSpecs,
} from '../../manifests/legacy-specs.js';
import type { FileIO } from '../../io/files/file-io.js';
import { schemaFor, selectSnapshot } from '../../metadata/index.js';
import type { Snapshot, TableMetadata } from '../../metadata/index.js';
import { isLocalFileIO } from '../../io/local/file-io.js';
import {
  dataPlanningPredicate,
  scanMetadataColumns,
} from '../metadata/columns.js';
import type { ScanMetadataColumns } from '../metadata/columns.js';
import type { ScanOptions } from '../planning/options.js';
import type { ScanOutputInput } from './index.js';
import type { ScanSource } from '../tasks/types.js';
import { planSnapshotFiles } from '../planning/snapshot-plan.js';
import {
  planSnapshotReadFiles, planSnapshotReadStream,
} from '../planning/file-plans.js';
import { scanSchema } from '../planning/scan-schema.js';
import type { FileScanTask } from '../planning/index.js';
import { rowsFromTasks } from '../tasks/processing.js';
import { assertScanTaskContext, plannedScanOptions } from '../tasks/context.js';

export interface ScanResultPlan {
  tasks?: readonly FileScanTask[] | undefined;
  metadataColumns?: ScanMetadataColumns | undefined;
  exposeTasks?: boolean;
  readEqualityManifests?: boolean;
}

function emptySnapshotSource(
  metadata: TableMetadata,
  options: ScanOptions<object>,
): Promise<undefined> | undefined {
  const { where } = options;
  if (!where) {
    return;
  }
  const schema = schemaFor(metadata);
  return import('../../predicate/index.js').then(({ bindScanPredicate }) => {
    bindScanPredicate(
      scanMetadataColumns(metadata, schema, options)?.schema ?? schema,
      where,
      false,
      options.caseSensitive,
      options.functions,
    );
    return undefined;
  });
}

function isSimpleLocalScan(
  io: FileIO,
  options: ScanOptions<object>,
): boolean {
  return isLocalFileIO(io) &&
    options.limit === undefined && options.where === undefined &&
    options.filter === undefined && options.fileConcurrency === undefined &&
    options.rowGroupConcurrency === undefined &&
    options.readLimits === undefined && options.encryption === undefined &&
    options.dataFileObserver === undefined;
}

function snapshotSource<T>(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<object>,
  output: ScanOutputInput<T, FileScanTask>,
  snapshot: Snapshot,
  tasks: readonly FileScanTask[] | undefined,
  metadataColumns: ScanMetadataColumns | undefined,
  exposeTasks: boolean | undefined,
  readEqualityManifests: boolean,
): ScanSource<FileScanTask> {
  const { countFile, finishTask, positioned } =
    typeof output === 'function' ? {} : output;
  const schema = scanSchema(metadata, snapshot, options);
  const filter = dataPlanningPredicate(
    schema,
    options.where,
    options.caseSensitive,
  );
  const metadataFilter = filter !== options.where;
  const planning = metadataFilter ? { ...options } : options;
  if (metadataFilter) {
    if (filter) {
      planning.where = filter;
    } else {
      delete planning.where;
    }
  }
  const addCount = options.filter || finishTask || metadataFilter
    ? undefined
    : countFile?.bind(output);
  const plan = exposeTasks || positioned || finishTask
    ? planSnapshotFiles
    : planSnapshotReadFiles;
  const streamLocalScan = isSimpleLocalScan(io, options);
  const stream = plan === planSnapshotReadFiles &&
    !countFile && !options.lineage && !options.metricsReporter &&
    (options.limit !== undefined || !isLocalFileIO(io) || streamLocalScan);
  return {
    schema,
    snapshot,
    metadataColumns,
    equalitySnapshots: readEqualityManifests ? [snapshot] : undefined,
    manifestTasks: tasks === undefined,
    plan: (scoped) =>
      tasks ??
      (stream
        ? planSnapshotReadStream(
          scoped,
          metadata,
          snapshot,
          schema,
          planning,
          options.limit !== undefined,
        )
        : plan(
          scoped,
          metadata,
          snapshot,
          schema,
          planning,
          undefined,
          addCount,
        )),
  };
}

function scanSource<T>(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<object>,
  output: ScanOutputInput<T, FileScanTask>,
  tasks: readonly FileScanTask[] | undefined,
  metadataColumns: ScanMetadataColumns | undefined,
  exposeTasks: boolean | undefined,
  readEqualityManifests: boolean,
): ScanSource<FileScanTask> | undefined | Promise<undefined> {
  const snapshot = selectSnapshot(metadata, options);
  if (tasks) {
    assertScanTaskContext(tasks, metadata, snapshot, options);
  }
  if (!snapshot) {
    return emptySnapshotSource(metadata, options);
  }
  return snapshotSource(
    io,
    metadata,
    options,
    output,
    snapshot,
    tasks,
    metadataColumns,
    exposeTasks,
    readEqualityManifests,
  );
}

export function scanResult<T>(
  io: FileIO,
  metadata: TableMetadata,
  options: ScanOptions<object>,
  output: ScanOutputInput<T, FileScanTask>,
  {
    tasks,
    metadataColumns,
    exposeTasks,
    readEqualityManifests = tasks === undefined,
  }: ScanResultPlan = {},
): AsyncGenerator<T, void, unknown> {
  options = plannedScanOptions(options, tasks);
  if (hasLegacySpecs(metadata)) {
    return (async function* () {
      const table = await recoverLegacyScanSpecs(io, metadata, options);
      yield* scanResult(io, table, options, output, {
        tasks, metadataColumns, readEqualityManifests,
        ...(exposeTasks !== undefined && { exposeTasks }),
      });
    })();
  }
  return rowsFromTasks(io, metadata, options, output, () =>
    scanSource(
      io,
      metadata,
      options,
      output,
      tasks,
      metadataColumns,
      exposeTasks,
      readEqualityManifests,
    ),
  );
}
