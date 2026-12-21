import { catalogError } from '../../errors.js';
import { RestInvalidJsonError } from '../errors.js';
import type { TableIdentifier } from '../../types.js';
import { scanChanges } from '../../../scan/changes/changelog.js';
import type { ChangelogEntry } from '../../../scan/changes/changelog.js';
import {
  cancellableReadIterator,
  withReadSignal,
} from '../../../io/files/file-io.js';
import { withReadBudget } from '../../../io/read/budget.js';
import { planTasks } from '../../../scan/planning/task-groups.js';
import {
  assertClientPlanning,
  assertServerPlan,
  requireTablePlanningMode,
  snapshotLoadMode,
  snapshotPlanningMode,
} from './planning-mode.js';
import {
  appendSnapshots,
  planAppendFiles,
  selectIncrementalSnapshots,
  validateIncrementalAppendOptions,
} from '../../../scan/changes/incremental.js';
import { assertTableUuid, schemaFor, selectSnapshot }
  from '../../../metadata/index.js';
import type { FormatVersion, Schema }
  from '../../../metadata/index.js';
import { bindScanPredicate } from '../../../predicate/index.js';
import { bindReadRestrictions } from '../restrictions.js';
import {
  appendScanRange,
  prefersServerSnapshotPlanning,
  serverStartConvention,
} from './selection.js';
import type {
  RestIncrementalAppendOptions,
  RestScanOptions,
  RestScanPlan,
  RestScanTaskGroup,
  RestScanTaskGroupPlan,
} from './index.js';
import type { DeferredRestScanPlan } from './types.js';
import { assertNoReadRestrictions } from '../catalog/restriction-shape.js';
import { advertisesTableEndpoint } from '../transport/transport.js';
import type {
  RestChangelogScanOptions,
  RestTableResponse,
} from '../types.js';
import {
  scanPlanningOptions,
  selectScanOutput,
} from './table-options.js';
import type { CatalogScan } from './table-output.js';
import type { ScanOutput } from '../../../scan/output/index.js';
import {
  planSnapshotReadFiles, planSnapshotReadStream,
} from '../../../scan/planning/file-plans.js';
import { scanSchema } from '../../../scan/planning/manifest-pruning.js';
import { groupRestTasks } from './task-grouping.js';
import { missingAppendBoundary, type RestScanAccess } from './scan-access.js';
import { RestScanExecution } from './scan-execution.js';

export class RestTableScan {
  private readonly execution: RestScanExecution;

  constructor(private readonly access: RestScanAccess) {
    this.execution = new RestScanExecution(access);
  }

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
      return this.execution.remotePlan(route, response, snapshot, settings);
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

  async planTableTaskGroups(
    id: TableIdentifier,
    options: RestScanOptions = {},
  ): Promise<RestScanTaskGroupPlan> {
    const settings = { ...options };
    const route = this.access.tableRoute(id);
    const scope = this.access.loadScope(settings);
    const table = await this.access.tables.loadForScan(
      route.path,
      id,
      scope,
      snapshotLoadMode(settings),
    );
    assertNoReadRestrictions(table);
    const snapshot = selectSnapshot(table.metadata, settings);
    const tableContext = {
      ...(table.metadataLocation !== undefined && {
        metadataLocation: table.metadataLocation,
      }),
      ...(table.metadata['table-uuid'] !== undefined && {
        tableUuid: table.metadata['table-uuid'],
      }),
    };
    if (!snapshot) {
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
        snapshotId: null,
        taskGroups: [],
        storageCredentials: [],
        ...tableContext,
      };
    }

    const schema = scanSchema(table.metadata, snapshot, settings);
    const restrictions = bindReadRestrictions(
      schema,
      table.readRestrictions,
      settings.functions,
    );
    const { selected } = selectScanOutput(table, schema, settings);
    const planning = scanPlanningOptions(
      settings, schema, selected, restrictions,
    );
    const missingPartitionTypes =
      (selected?.partitionProjection?.unfamiliar.size ?? 0) > 0;
    const requested = snapshotPlanningMode(settings, { snapshot });
    const required = requireTablePlanningMode(table, requested);
    const serverPlanning = advertisesTableEndpoint(
      this.access.endpoints, 'POST', 'plan',
    );
    const preferServer = serverPlanning &&
      prefersServerSnapshotPlanning(table, snapshot) &&
      (!missingPartitionTypes || restrictions !== undefined);
    const mode = required ?? requested ?? (preferServer ? 'server' : 'client');

    if (mode === 'server') {
      if (missingPartitionTypes) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'Server-side scan planning cannot recover historical ' +
            '_partition field types from manifests',
        );
      }
      try {
        const plan = await this.execution.remotePlan(
          route, table, snapshot, planning,
        );
        return {
          snapshotId: plan.snapshotId,
          taskGroups: groupRestTasks(plan.tasks, table.metadata),
          storageCredentials: plan.storageCredentials,
          ...(plan.planId !== undefined && { planId: plan.planId }),
          ...tableContext,
        };
      } catch (error) {
        if (
          !(error instanceof RestInvalidJsonError) ||
          required !== undefined || settings.planning !== undefined ||
          table.readRestrictions !== undefined
        ) {
          throw error;
        }
        settings.signal?.throwIfAborted();
      }
    }

    const io = withReadBudget(
      await this.access.tables.fileIO(route.path, table, scope),
      settings.readLimits?.inFlightReadBytes,
    );
    const taskGroups = await planTasks(
      withReadSignal(io, settings.signal),
      table.metadata,
      { ...planning, signal: settings.signal },
    );
    return {
      snapshotId: snapshot['snapshot-id'],
      taskGroups,
      storageCredentials: [],
      ...tableContext,
    };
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
    return this.execution.remotePlan(route, table, snapshot, settings, range);
  }

  async *snapshot<T>(
    id: TableIdentifier,
    options: RestScanOptions,
    output: (schema: Schema, version: FormatVersion) => ScanOutput<T>,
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
    yield* this.execution.readScan(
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

  async *scanPlannedTaskGroup<T>(
    id: TableIdentifier,
    group: RestScanTaskGroup,
    options: RestScanOptions,
    output: (schema: Schema, version: FormatVersion) => ScanOutput<T>,
  ): AsyncGenerator<T, void, unknown> {
    const settings = { ...options, snapshotId: group.snapshotId };
    const route = this.access.tableRoute(id);
    const scope = this.access.loadScope(settings);
    const table = await this.access.tables.loadForScan(
      route.path,
      id,
      scope,
      snapshotLoadMode(settings),
    );
    if (group.tableUuid !== undefined) {
      assertTableUuid(table.metadata, group.tableUuid);
    }
    if (
      group.metadataLocation !== undefined &&
      table.metadataLocation !== group.metadataLocation
    ) {
      throw catalogError(
        'INVALID_OPERATION',
        'Iceberg scan task group uses a different table metadata version',
      );
    }
    const snapshot = selectSnapshot(table.metadata, settings);
    if (!snapshot) {
      throw catalogError(
        'INVALID_OPERATION',
        `Iceberg scan snapshot ${group.snapshotId} is unavailable`,
      );
    }
    const schema = scanSchema(table.metadata, snapshot, settings);
    const source: CatalogScan<RestScanOptions<object>> = {
      snapshot,
      server: {},
    };
    const plan: DeferredRestScanPlan = {
      snapshotId: group.snapshotId,
      tasks: [...group.tasks],
      storageCredentials: [...group.storageCredentials],
      ...(group.planId !== undefined && { planId: group.planId }),
    };
    yield* this.execution.readScan(
      route, table, schema, settings, output, source, plan,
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
    yield* this.execution.readScan(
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


}

const restIncrementalOptionNames: readonly string[] = [
  'referencedBy', 'planning', 'planningTimeoutMs', 'predicateEncoding',
  'statsFields', 'serverStart',
];
