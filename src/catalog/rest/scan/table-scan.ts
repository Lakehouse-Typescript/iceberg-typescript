import { requiredValue } from '../../../required-value.js';
import { catalogError } from '../../errors.js';
import type { TableIdentifier } from '../../types.js';
import { scanChanges } from '../../../scan/changes/changelog.js';
import type { ChangelogEntry } from '../../../scan/changes/changelog.js';
import { cancellableReadIterator } from '../../../io/files/file-io.js';
import {
  assertClientPlanning,
  assertServerPlan,
  requireTablePlanningMode,
  snapshotLoadMode,
  snapshotPlanningMode,
  type planningMode,
} from './planning-mode.js';
import {
  appendSnapshots,
  planAppendFiles,
  selectIncrementalSnapshots,
  validateIncrementalAppendOptions,
} from '../../../scan/changes/incremental.js';
import { assertTableUuid, schemaFor, selectSnapshot }
  from '../../../metadata/index.js';
import type { Schema, Snapshot }
  from '../../../metadata/index.js';
import { bindScanPredicate } from '../../../predicate/index.js';
import { RestInvalidJsonError } from '../errors.js';
import type { RestMetricsReporter } from '../metrics.js';
import { bindReadRestrictions } from '../restrictions.js';
import {
  appendScanRange,
  hasVerifiableManifests,
  prefersServerSnapshotPlanning,
  serverStartConvention,
  splitAppendLineageRange,
} from './selection.js';
import type {
  RestAppendRange,
  RestIncrementalAppendOptions,
  RestScanOptions,
  RestScanPlan,
} from './index.js';
import type { DeferredRestScanPlan } from './types.js';
import type { RestTableAccess, TableRoute } from '../table-access.js';
import { advertisesTableEndpoint } from '../transport/transport.js';
import type { RequestScope, RestTransport } from '../transport/transport.js';
import type {
  RestChangelogScanOptions,
  RestLoadOptions,
  RestTableResponse,
} from '../types.js';
import {
  scanPlanningOptions,
  selectScanOutput,
} from './table-options.js';
import {
  readClientScan,
  readServerScan,
  type CatalogScan,
  type TableScanOutput,
} from './table-output.js';
import type { ScanMetadataColumns } from '../../../scan/metadata/columns.js';
import type { ScanOutput } from '../../../scan/output/index.js';
import { ScanRowLimit } from '../../../scan/planning/options.js';
import {
  planSnapshotReadFiles, planSnapshotReadStream,
} from '../../../scan/planning/file-plans.js';
import { scanSchema } from '../../../scan/planning/manifest-pruning.js';

const missingAppendBoundary =
  'The REST incremental range has no start boundary for this server';

interface RestScanAccess {
  tables: RestTableAccess;
  metrics: RestMetricsReporter;
  transport: RestTransport;
  properties: Readonly<Record<string, string>>;
  endpoints: readonly string[];
  tableRoute(id: TableIdentifier): TableRoute;
  loadScope(options: RestLoadOptions): RequestScope;
}

export class RestTableScan {
  constructor(private readonly access: RestScanAccess) {}

  async planTableScan(
    id: TableIdentifier,
    options: RestScanOptions = {},
    bound?: RestTableResponse,
  ): Promise<RestScanPlan> {
    const route = this.access.tableRoute(id);
    const settings = { ...options };
    const response = bound ?? await this.access.tables.loadForScan(
      route.path,
      id,
      this.access.loadScope(settings),
      snapshotLoadMode(settings),
    );
    assertServerPlan(response, settings);
    const snapshot = selectSnapshot(response.metadata, settings);
    if (snapshot) {
      return this.remotePlan(route, response, snapshot, settings);
    }
    if (settings.where) {
      bindScanPredicate(
        schemaFor(response.metadata),
        settings.where,
        false,
        settings.caseSensitive,
        settings.functions,
      );
    }
    return { snapshotId: null, tasks: [], storageCredentials: [] };
  }

  async planTableAppendScan(
    id: TableIdentifier,
    options: RestIncrementalAppendOptions = {},
  ): Promise<RestScanPlan> {
    validateIncrementalAppendOptions(options, restIncrementalOptionNames);
    const settings = { ...options };
    const route = this.access.tableRoute(id);
    const table = await this.access.tables.load(
      route.path,
      id,
      this.access.loadScope(settings),
    );
    assertServerPlan(table, settings);
    const snapshots = selectIncrementalSnapshots(table.metadata, settings);
    const appends = appendSnapshots(snapshots);
    const snapshot = snapshots.at(-1);
    const range = appendScanRange(snapshots, serverStartConvention(
      settings, table.config, this.access.properties,
    ));
    if (!snapshot || !appends.length) {
      if (settings.where) {
        bindScanPredicate(
          schemaFor(table.metadata),
          settings.where,
          false,
          settings.caseSensitive,
          settings.functions,
        );
      }
      return {
        snapshotId: snapshot?.['snapshot-id'] ?? null,
        tasks: [],
        storageCredentials: [],
      };
    }
    if (!range) {
      throw catalogError('INVALID_OPERATION', missingAppendBoundary);
    }
    return this.remotePlan(route, table, snapshot, settings, range);
  }

  async *snapshot<T>(
    id: TableIdentifier,
    options: RestScanOptions,
    output: (schema: Schema) => ScanOutput<T>,
    bound?: RestTableResponse,
  ): AsyncGenerator<T, void, unknown> {
    const settings = { ...options };
    const route = this.access.tableRoute(id);
    const scope = this.access.loadScope(settings);
    const latest = await this.access.tables.loadForScan(
      route.path,
      id,
      scope,
      snapshotLoadMode(settings),
    );
    let table = latest;
    if (bound) {
      const uuid = bound.metadata['table-uuid'];
      assertTableUuid(latest.metadata, uuid);
      if (!uuid && latest.metadataLocation !== bound.metadataLocation) {
        throw catalogError(
          'COMMIT_BASE_REPLACED',
          'Cannot verify an updated table without a table UUID',
        );
      }
      table = { ...latest, metadata: bound.metadata };
    }
    const snapshot = selectSnapshot(table.metadata, settings);
    const schema = snapshot
      ? scanSchema(table.metadata, snapshot, settings)
      : schemaFor(table.metadata);
    yield* this.readScan(
      route,
      table,
      schema,
      settings,
      output,
      snapshot && {
        snapshot,
        server: {},
        client: (io, metadata, planning, counts, addCount) =>
          planSnapshotReadFiles(
            io,
            metadata,
            snapshot,
            schema,
            planning,
            counts,
            addCount,
          ),
        stream: (io, metadata, planning, limited) =>
          planSnapshotReadStream(
            io, metadata, snapshot, schema, planning, limited,
          ),
      },
    );
  }

  scanChanges(
    id: TableIdentifier,
    options: RestChangelogScanOptions = {},
  ): AsyncGenerator<ChangelogEntry, void, unknown> {
    const catalog = this;
    return cancellableReadIterator(options.signal, async function* (signal) {
      const settings = { ...options, signal };
      if (settings.planning !== undefined && settings.planning !== 'client') {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'REST changelog scans require client-side planning',
        );
      }
      const path = catalog.access.tableRoute(id).path;
      const scope = catalog.access.loadScope(settings);
      const table = await catalog.access.tables.load(path, id, scope);
      assertClientPlanning(table);
      const restrictions = bindReadRestrictions(
        schemaFor(table.metadata),
        table.readRestrictions,
        settings.functions,
      );
      const io = await catalog.access.tables.fileIO(path, table, scope);
      yield* scanChanges(io, table.metadata, settings, restrictions);
    });
  }

  async *appends<T>(
    id: TableIdentifier,
    settings: RestIncrementalAppendOptions<object>,
    output: ScanOutput<T>,
  ): AsyncGenerator<T, void, unknown> {
    validateIncrementalAppendOptions(settings, restIncrementalOptionNames);
    const route = this.access.tableRoute(id);
    const table = await this.access.tables.load(
      route.path,
      id,
      this.access.loadScope(settings),
    );
    const snapshots = selectIncrementalSnapshots(table.metadata, settings);
    const appends = appendSnapshots(snapshots);
    const snapshot = snapshots.at(-1);
    const range = appendScanRange(snapshots, serverStartConvention(
      settings, table.config, this.access.properties,
    ));
    const schema = schemaFor(table.metadata);
    const hasAppends = snapshot && appends.length;
    yield* this.readScan(
      route,
      table,
      schema,
      settings,
      () => output,
      hasAppends
        ? {
            snapshot,
            partitionSnapshots: snapshots,
            ...(range && { server: { range } }),
            client: (io, metadata, planning, counts) =>
              planAppendFiles(io, metadata, planning, counts),
          }
        : undefined,
    );
  }

  private async *readScan<Options extends RestScanOptions, T>(
    route: TableRoute,
    table: RestTableResponse,
    schema: Schema,
    settings: Options,
    outputForSchema: (schema: Schema) => ScanOutput<T>,
    source: CatalogScan<Options> | undefined,
  ): AsyncGenerator<T, void, unknown> {
    const requestedPlanning = snapshotPlanningMode(settings, source);
    const required = requireTablePlanningMode(table, requestedPlanning);
    const serverPlanning =
      source?.server &&
      advertisesTableEndpoint(this.access.endpoints, 'POST', 'plan');
    const restrictions = bindReadRestrictions(
      schema,
      table.readRestrictions,
      settings.functions,
    );
    const { limit, selected } = selectScanOutput(table, schema, settings);
    const makeOutput = (columns?: ScanMetadataColumns) =>
      outputForSchema(columns?.hasProjection ? columns.schema : schema);
    if (limit === 0 || !source) {
      if (limit !== 0 && settings.where) {
        bindScanPredicate(
          selected?.schema ?? schema,
          settings.where,
          false,
          settings.caseSensitive,
          settings.functions,
        );
      }
      const empty = makeOutput(selected).finish?.();
      if (empty !== undefined) {
        yield empty;
      }
      return;
    }
    const missingPartitionTypes =
      (selected?.partitionProjection?.unfamiliar.size ?? 0) > 0;
    const preferServer =
      serverPlanning &&
      prefersServerSnapshotPlanning(table, source.snapshot) &&
      (!missingPartitionTypes || restrictions !== undefined);
    const mode =
      required ?? requestedPlanning ?? (preferServer ? 'server' : 'client');
    const scope = this.access.loadScope(settings);
    const planning = scanPlanningOptions(
      settings, schema, selected, restrictions,
    );
    const { tables, metrics } = this.access;
    const context = {
      tables, metrics, route, table, schema, settings, planning, source, scope,
      selected, restrictions, makeOutput,
    };
    let rows: AsyncGenerator<T, void, unknown>;
    if (mode === 'server') {
      rows = this.readRemoteRows(context, required, missingPartitionTypes);
    } else {
      rows = await readClientScan(context, missingPartitionTypes);
    }
    for await (const row of rows) {
      settings.signal?.throwIfAborted();
      yield row;
    }
  }

  private async *readRemoteRows<Options extends RestScanOptions, T>(
    context: TableScanOutput<Options, T>,
    required: ReturnType<typeof planningMode>,
    missingPartitionTypes: boolean,
  ): AsyncGenerator<T, void, unknown> {
    const { route, table, source, settings, planning, selected, restrictions } =
      context;
    const range = source.server?.range;
    const snapshots = source.partitionSnapshots;
    if (
      range && snapshots && (required || restrictions) &&
      (settings.lineage || selected?.lineageFields.length)
    ) {
      const segments = splitAppendLineageRange(snapshots, range);
      if (segments.length) {
        yield* this.readServerSegments(
          context, segments, missingPartitionTypes,
        );
        return;
      }
    }
    const plan = await this.tryRemotePlan(
      route, table, source, settings, planning, required,
      missingPartitionTypes,
      !!settings.lineage || !!context.selected?.lineageFields.length,
    );
    yield* plan
      ? await readServerScan(context, plan, !required)
      : await readClientScan(context, missingPartitionTypes);
  }

  private async *readServerSegments<Options extends RestScanOptions, T>(
    context: TableScanOutput<Options, T>,
    segments: ReturnType<typeof splitAppendLineageRange>,
    missingPartitionTypes: boolean,
  ): AsyncGenerator<T, void, unknown> {
    const { route, table, settings, planning } = context;
    const rowLimit = settings.limit === undefined
      ? undefined : new ScanRowLimit(settings.limit);
    for (const { snapshot, snapshots, range } of segments) {
      settings.signal?.throwIfAborted();
      const source = {
        ...context.source, snapshot, partitionSnapshots: snapshots,
        server: { range },
      };
      const plan = await this.tryRemotePlan(
        route, table, source, settings, planning, 'server',
        missingPartitionTypes,
        !!settings.lineage || !!context.selected?.lineageFields.length,
      );
      yield* await readServerScan(
        { ...context, source }, requiredValue(
          plan,
          "readServerSegments plan value",
        ), false, rowLimit,
      );
      if (rowLimit?.remaining === 0) {
        return;
      }
    }
  }

  private async tryRemotePlan<Options extends RestScanOptions>(
    route: TableRoute,
    table: RestTableResponse,
    source: CatalogScan<Options>,
    settings: RestScanOptions,
    planning: RestScanOptions,
    required: ReturnType<typeof planningMode>,
    missingPartitionTypes: boolean,
    needsLineage: boolean,
  ): Promise<DeferredRestScanPlan | undefined> {
    const { server } = source;
    if (!server) {
      throw catalogError('INVALID_OPERATION', missingAppendBoundary);
    }
    if (missingPartitionTypes) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'Server-side scan planning cannot recover historical ' +
          '_partition field types from manifests',
      );
    }
    try {
      return await this.remotePlan(
        route,
        table,
        source.snapshot,
        planning,
        server.range,
        !needsLineage && (
          required === 'server' ||
          settings.planning === 'server' ||
          table.readRestrictions !== undefined
        ),
      );
    } catch (error) {
      if (
        !(error instanceof RestInvalidJsonError) ||
        required !== undefined ||
        settings.planning !== undefined ||
        table.readRestrictions !== undefined
      ) {
        throw error;
      }
      settings.signal?.throwIfAborted();
    }
  }

  private async remotePlan(
    route: TableRoute,
    table: RestTableResponse,
    snapshot: Snapshot,
    options: RestScanOptions,
    range?: RestAppendRange,
    deferTasks = false,
  ): Promise<DeferredRestScanPlan> {
    if (options.verifyManifests && hasVerifiableManifests(snapshot)) {
      throw catalogError(
        'UNSUPPORTED_FEATURE', 'Manifest verification requires client planning',
      );
    }
    const started = this.access.metrics.start();
    const { transport, endpoints, properties } = this.access;
    const { planRemoteScan, planRemoteScanForScan } =
      await import('./planning.js');
    const args: Parameters<typeof planRemoteScan>[0] = {
      transport,
      supports: (method, suffix) =>
        !endpoints.length || advertisesTableEndpoint(endpoints, method, suffix),
      properties,
      tablePath: route.path,
      table,
      snapshot,
      options,
      range,
    };
    const defer = deferTasks && started === undefined &&
      (!endpoints.length || advertisesTableEndpoint(
        endpoints, 'POST', 'tasks',
      ));
    const { plan, schema } = defer
      ? await planRemoteScanForScan({ ...args, deferTasks: true })
      : await planRemoteScan(args);
    this.access.metrics.queueScan(
      route,
      table,
      snapshot,
      schema,
      options,
      plan.tasks,
      started,
    );
    return plan;
  }
}

const restIncrementalOptionNames: readonly string[] = [
  'referencedBy', 'planning', 'planningTimeoutMs', 'predicateEncoding',
  'statsFields', 'serverStart',
];
