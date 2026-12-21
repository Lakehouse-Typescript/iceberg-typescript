import {
  hasLegacySpecs, recoverLegacySpecs,
} from '../../../manifests/legacy-specs.js';
import { catalogError } from '../../errors.js';
import { withReadSignal, type FileIO } from '../../../io/files/file-io.js';
import { withReadBudget } from '../../../io/read/budget.js';
import type { Schema, Snapshot, TableMetadata }
  from '../../../metadata/index.js';
import { scanPlanningOptions } from './table-options.js';
import { restFileLineage, restoreRestFileLineage } from './lineage.js';
import type { RestMetricsReporter } from '../metrics.js';
import type { bindReadRestrictions } from '../restrictions.js';
import type { RestTableAccess, TableRoute } from '../table-access.js';
import type { RequestScope } from '../transport/transport.js';
import type { RestTableResponse } from '../types.js';
import { scanRestOutput } from '../../../scan/index.js';
import { trackScanPlan } from '../../../scan/metadata/metrics.js';
import {
  resolveScanMetadataColumns, scanMetadataColumns,
  type ScanMetadataColumns,
} from '../../../scan/metadata/columns.js';
import type { ScanOutput } from '../../../scan/output/index.js';
import type { ScanRowLimit } from '../../../scan/planning/options.js';
import type {
  FileScanTask,
  ManifestPlanCounts,
  ScanSourceTask,
} from '../../../scan/planning/index.js';
import type { ScanTaskPlan } from '../../../scan/tasks/types.js';
import type {
  DeferredRestScanPlan, RestAppendRange, RestScanOptions,
} from './types.js';

export interface CatalogScan<Options extends RestScanOptions> {
  snapshot: Snapshot;
  partitionSnapshots?: Snapshot[];
  server?: { range?: RestAppendRange };
  client?(
    io: FileIO,
    metadata: TableMetadata,
    options: Options,
    counts?: ManifestPlanCounts,
    addCount?: (rows: bigint) => void,
  ): Promise<FileScanTask[]>;
  stream?(
    io: FileIO, metadata: TableMetadata, options: Options, limited: boolean,
  ): Promise<ScanTaskPlan<FileScanTask>>;
}

export interface TableScanOutput<Options extends RestScanOptions, T> {
  tables: RestTableAccess;
  metrics: RestMetricsReporter;
  route: TableRoute;
  table: RestTableResponse;
  schema: Schema;
  settings: Options;
  planning: Options;
  source: CatalogScan<Options>;
  scope: RequestScope;
  selected: ScanMetadataColumns | undefined;
  restrictions: ReturnType<typeof bindReadRestrictions>;
  makeOutput(columns?: ScanMetadataColumns): ScanOutput<T>;
}

function storageScanOptions(
  settings: RestScanOptions,
  table: RestTableResponse,
): RestScanOptions {
  // A vended credential refresh can supply only the scope requested next.
  return table.storageCredentials.length &&
    settings.fileConcurrency === undefined
    ? { ...settings, fileConcurrency: 1 }
    : settings;
}

export async function readServerScan<Options extends RestScanOptions, T>(
  {
    tables, route, table, schema, settings, planning, source, scope, selected,
    restrictions, makeOutput,
  }: TableScanOutput<Options, T>,
  plan: DeferredRestScanPlan,
  allowLineage: boolean,
  rowLimit?: ScanRowLimit,
): Promise<AsyncGenerator<T, void, unknown>> {
  const range = source.server?.range;
  const readLineage = settings.lineage || selected?.lineageFields.length;
  const timestamps = table.metadata['format-version'] === 4 &&
    source.snapshot['root-manifest'] !== undefined;
  try {
    if (readLineage && plan.deferredTasks) {
      for await (const task of plan.deferredTasks) {
        plan.tasks.push(task);
      }
    }
    const recoverFirstRowId = !!readLineage && (range
      ? source.partitionSnapshots?.some((snapshot) =>
          snapshot.summary?.operation === 'append' &&
          snapshot['first-row-id'] !== undefined
        ) === true
      : source.snapshot['first-row-id'] !== undefined);
    let lookup: ReturnType<typeof restFileLineage> | undefined;
    const output = makeOutput(selected);
    if (plan.deferredTasks) {
      plan.storageCredentials.unshift(...table.storageCredentials);
    }
    const authorized = plan.deferredTasks || plan.storageCredentials.length
      ? { ...table, storageCredentials: plan.storageCredentials }
      : table;
    const io = withReadBudget(
      await tables.fileIO(route.path, authorized, scope, plan.planId),
      settings.readLimits?.inFlightReadBytes,
    );
    if (readLineage && allowLineage && !restrictions) {
      const scoped = withReadSignal(io, settings.signal);
      const client = source.client;
      const appends = range && client
        ? () => {
            const unfiltered = { ...planning };
            delete unfiltered.where;
            return client(scoped, table.metadata, unfiltered);
          }
        : undefined;
      lookup = restFileLineage(
        scoped,
        table.metadata,
        source.snapshot,
        settings,
        plan.tasks,
        recoverFirstRowId,
        appends,
      );
    }
    async function* taskStream(): AsyncGenerator<
      ScanSourceTask, void, unknown
    > {
      yield* plan.tasks;
      if (plan.deferredTasks) {
        yield* plan.deferredTasks;
      }
    }
    const rows = scanRestOutput(
      io,
      table.metadata,
      schema,
      storageScanOptions(settings, authorized),
      output,
      () => recoverFirstRowId || (readLineage && timestamps)
        ? restoreRestFileLineage(
            plan.tasks, lookup, recoverFirstRowId, timestamps,
          )
        : taskStream(),
      restrictions,
      lookup && (async (task) =>
        (await lookup(task))?.dataSequenceNumber ?? undefined
      ),
      { metadataColumns: selected, rowLimit },
    );
    return (async function* (): AsyncGenerator<T, void, unknown> {
      const iterator = rows[Symbol.asyncIterator]();
      try {
        for (;;) {
          const next = await iterator.next();
          if (next.done) {
            return;
          }
          yield next.value;
        }
      } finally {
        await plan.close?.();
        await iterator.return?.(undefined);
      }
    })();
  } catch (error) {
    await plan.close?.();
    throw error;
  }
}

export async function readClientScan<Options extends RestScanOptions, T>(
  {
    tables, metrics, route, table, schema, settings, planning, source, scope,
    selected, restrictions, makeOutput,
  }: TableScanOutput<Options, T>,
  missingPartitionTypes: boolean,
): Promise<AsyncGenerator<T, void, unknown>> {
  const io = withReadBudget(
    await tables.fileIO(route.path, table, scope),
    settings.readLimits?.inFlightReadBytes,
  );
  if (hasLegacySpecs(table.metadata)) {
    const snapshots = source.partitionSnapshots ?? [source.snapshot];
    const metadata = await recoverLegacySpecs(io, table.metadata, {
      ...settings, snapshots,
    });
    table = { ...table, metadata };
    selected = scanMetadataColumns(metadata, schema, settings);
    planning = scanPlanningOptions(settings, schema, selected, restrictions);
    missingPartitionTypes =
      (selected?.partitionProjection?.unfamiliar.size ?? 0) > 0;
  }
  const metadataFilter = selected?.hasPredicate;
  const metadataProjection = selected?.hasProjection;
  const metadataColumns = missingPartitionTypes
    ? await resolveScanMetadataColumns(
        io,
        table.metadata,
        schema,
        settings,
        source.partitionSnapshots ?? source.snapshot,
        selected,
      )
    : selected;
  const output = makeOutput(metadataColumns);
  return scanRestOutput(
    io,
    table.metadata,
    schema,
    storageScanOptions(settings, table),
    output,
    async (scoped) => {
      const started = metrics.start();
      const reporter = settings.metricsReporter;
      if (
        source.stream && started === undefined && !reporter &&
        !output.countFile &&
        !settings.lineage &&
        !metadataColumns?.lineageFields.length
      ) {
        return source.stream(
          scoped, table.metadata, planning, settings.limit !== undefined,
        );
      }
      const counts: ManifestPlanCounts | undefined =
        started === undefined && !reporter
          ? undefined
          : {
              dataManifests: 0,
              deleteManifests: 0,
              scannedDataManifests: 0,
              scannedDeleteManifests: 0,
              skippedDataFiles: 0,
            };
      const addCount =
        settings.filter || restrictions || metadataFilter
          ? undefined
          : output.countFile?.bind(output);
      const observed = reporter && trackScanPlan(
        scoped, table.metadata, source.snapshot, schema, reporter, planning,
        counts,
      );
      if (!source.client) {
        throw catalogError(
          'INVALID_OPERATION', 'REST scan has no client task source',
        );
      }
      const tasks: readonly ScanSourceTask[] = await source.client(
        scoped, table.metadata, planning, counts, addCount,
      );
      if (observed) {
        for (const task of tasks) {
          observed.add(task);
        }
        observed.finish();
      }
      metrics.queueScan(
        route,
        table,
        source.snapshot,
        schema,
        metadataFilter || metadataProjection ? planning : settings,
        tasks,
        started,
        counts,
      );
      return tasks;
    },
    restrictions,
    undefined,
    { metadataColumns, equalitySnapshots: [source.snapshot] },
  );
}
