import {
  hasLegacySpecs, recoverLegacyScanSpecs,
} from '../manifests/legacy-specs.js';
import type { FileIO } from '../io/file-io.js';
import { schemaFor, selectSnapshot } from '../metadata/index.js';
import type { TableMetadata } from '../metadata/index.js';
import { isLocalFileIO } from '../io/local/file-io.js';
import {
  dataPlanningPredicate,
  scanMetadataColumns,
} from './metadata-columns.js';
import type { ScanMetadataColumns } from './metadata-columns.js';
import type { ScanOptions } from './options.js';
import type { ScanOutputInput } from './output.js';
import { planSnapshotFiles } from './planning/snapshot-plan.js';
import {
  planSnapshotReadFiles, planSnapshotReadStream,
} from './planning/file-plans.js';
import { scanSchema } from './planning/scan-schema.js';
import type { FileScanTask } from './planning.js';
import { rowsFromTasks } from './tasks.js';
import { assertScanTaskContext } from './task-context.js';

export interface ScanResultPlan {
  tasks?: readonly FileScanTask[] | undefined;
  metadataColumns?: ScanMetadataColumns | undefined;
  exposeTasks?: boolean;
  readEqualityManifests?: boolean;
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
  if (hasLegacySpecs(metadata)) {
    return (async function* () {
      const table = await recoverLegacyScanSpecs(io, metadata, options);
      yield* scanResult(io, table, options, output, {
        tasks, metadataColumns, readEqualityManifests,
        ...(exposeTasks !== undefined && { exposeTasks }),
      });
    })();
  }
  const { countFile, finishTask, positioned } =
    typeof output === 'function' ? {} : output;
  return rowsFromTasks(io, metadata, options, output, () => {
    const snapshot = selectSnapshot(metadata, options);
    if (tasks) {
      assertScanTaskContext(tasks, metadata, snapshot, options);
    }
    if (!snapshot) {
      const { where } = options;
      if (where) {
        const schema = schemaFor(metadata);
        return import('../predicate/index.js').then(({ bindScanPredicate }) => {
          bindScanPredicate(
            scanMetadataColumns(metadata, schema, options)?.schema ?? schema,
            where, false, options.caseSensitive, options.functions,
          );
          return undefined;
        });
      }
      return;
    }
    const schema = scanSchema(metadata, snapshot, options);
    const filter = dataPlanningPredicate(
      schema, options.where, options.caseSensitive,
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
    const addCount =
      options.filter || finishTask || metadataFilter
        ? undefined
        : countFile?.bind(output);
    const plan =
      exposeTasks || positioned || finishTask
        ? planSnapshotFiles
        : planSnapshotReadFiles;
    const stream =
      plan === planSnapshotReadFiles &&
      !countFile && !options.lineage && !options.metricsReporter &&
      (options.limit !== undefined || !isLocalFileIO(io));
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
              scoped, metadata, snapshot, schema, planning,
              options.limit !== undefined,
            )
          : plan(scoped, metadata, snapshot, schema, planning, undefined,
              addCount)),
    };
  });
}
