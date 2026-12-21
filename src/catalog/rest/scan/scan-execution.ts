import { requiredValue } from '../../../required-value.js';
import { catalogError } from '../../errors.js';
import { RestInvalidJsonError } from '../errors.js';
import { bindScanPredicate } from '../../../predicate/index.js';
import type { RestScanAccess } from './scan-access.js';
import type { RestAppendRange, RestScanOptions } from './index.js';
import type { DeferredRestScanPlan } from './types.js';
import { bindReadRestrictions } from '../restrictions.js';
import { advertisesTableEndpoint } from '../transport/transport.js';
import type { TableRoute } from '../table-access.js';
import type { RestTableResponse } from '../types.js';
import {
  hasVerifiableManifests,
  prefersServerSnapshotPlanning,
  splitAppendLineageRange,
} from './selection.js';
import { missingAppendBoundary } from './scan-access.js';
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
import type { FormatVersion, Schema, Snapshot }
  from '../../../metadata/index.js';
import {
  requireTablePlanningMode,
  snapshotPlanningMode,
  type planningMode,
} from './planning-mode.js';

export class RestScanExecution {
  constructor(private readonly access: RestScanAccess) {}

  async *readScan<Options extends RestScanOptions, T>(
    route: TableRoute,
    table: RestTableResponse,
    schema: Schema,
    settings: Options,
    outputForSchema: (schema: Schema, version: FormatVersion) => ScanOutput<T>,
    source: CatalogScan<Options> | undefined,
    planned?: DeferredRestScanPlan,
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
      outputForSchema(
        columns?.hasProjection ? columns.schema : schema,
        table.metadata['format-version'],
      );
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
    if (planned) {
      rows = await readServerScan(context, planned, false);
    } else if (mode === 'server') {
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
          'readServerSegments plan value',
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

  async remotePlan(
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
