import { IcebergError } from '../errors.js';
import { isRecord } from '../metadata/values.js';
import type { CatalogMaintenancePolicyStore }
  from '../catalog/sql/maintenance-policies.js';
import {
  defaultMaintenanceIntervalMs,
  defaultOrphanFileAgeMs,
  normalizeMaintenancePolicyScope,
  normalizeMaintenancePolicyType,
} from '../catalog/sql/maintenance-policies.js';
import type { Namespace, TableIdentifier } from '../catalog/types.js';
import type {
  CatalogTask,
  CatalogTaskQueue,
  EnqueueCatalogTask,
} from '../catalog/sql/tasks.js';
import type {
  CatalogMaintenanceChangeStore,
} from '../catalog/sql/maintenance-changes.js';
import type { LocalTable } from '../table/local-table.js';
import { GC_ENABLED } from '../table/properties.js';
import type { SnapshotCleanupLevel } from './expiration-files.js';
import {
  runCatalogTaskWorker,
} from './task-worker.js';
import type { CatalogTaskWorkerOptions } from './task-worker.js';
import {
  catalogMaintenanceReconcileTaskType,
  catalogMaintenanceTaskType,
} from './catalog-maintenance-constants.js';
import {
  maintenanceDedupeKey,
  numberSetting,
  reconcileCatalogMaintenance,
  reconcileTrackedCatalogMaintenance,
} from './catalog-maintenance-scheduler.js';
export { reconcileCatalogMaintenance }
  from './catalog-maintenance-scheduler.js';

export { catalogMaintenanceTaskType } from './catalog-maintenance-constants.js';
export {
  catalogMaintenanceReconcileTaskType,
} from './catalog-maintenance-constants.js';
export const defaultMaintenanceScheduleCheckIntervalMs = 5 * 60 * 1000;
export const defaultMaintenanceFullReconcileIntervalMs = 24 * 60 * 60 * 1000;

export interface CatalogMaintenanceWorkerCatalog extends
  CatalogTaskQueue, CatalogMaintenancePolicyStore,
  Partial<CatalogMaintenanceChangeStore> {
  listNamespaces(
    parent?: Namespace,
    options?: { signal?: AbortSignal },
  ): string[][] | Promise<string[][]>;
  listNamespacesPage?(
    parent: Namespace,
    options: MaintenancePageRequest,
  ): MaintenancePage<Namespace> | Promise<MaintenancePage<Namespace>>;
  listTables(
    namespace: Namespace,
    options?: { signal?: AbortSignal },
  ): TableIdentifier[] | Promise<TableIdentifier[]>;
  listTablesPage?(
    namespace: Namespace,
    options: MaintenancePageRequest,
  ): MaintenancePage<TableIdentifier> |
    Promise<MaintenancePage<TableIdentifier>>;
  loadTable(
    identifier: TableIdentifier,
    options?: { signal?: AbortSignal },
  ): Promise<LocalTable>;
  tableExists?(
    identifier: TableIdentifier,
  ): Promise<boolean> | boolean;
  getLatestTaskByDedupeKey(
    dedupeKey: string,
  ): CatalogTask | undefined | Promise<CatalogTask | undefined>;
}

export interface MaintenancePageRequest {
  pageToken: string;
  pageSize: number;
  signal?: AbortSignal;
}

export interface MaintenancePage<Value> {
  values: readonly Value[];
  nextPageToken: string | null;
}

export interface CatalogMaintenanceWorkerOptions
  extends Omit<CatalogTaskWorkerOptions, 'onTaskSuccess'> {
  scheduleCheckIntervalMs?: number;
  fullReconcileIntervalMs?: number;
}

export async function runCatalogMaintenanceWorker(
  catalog: CatalogMaintenanceWorkerCatalog,
  options: CatalogMaintenanceWorkerOptions = {},
): Promise<void> {
  const checkIntervalMs = options.scheduleCheckIntervalMs ??
    defaultMaintenanceScheduleCheckIntervalMs;
  const fullReconcileIntervalMs = options.fullReconcileIntervalMs ??
    defaultMaintenanceFullReconcileIntervalMs;
  if (
    !Number.isSafeInteger(checkIntervalMs) || checkIntervalMs < 1000 ||
    checkIntervalMs > 24 * 60 * 60 * 1000 ||
    !Number.isSafeInteger(fullReconcileIntervalMs) ||
    fullReconcileIntervalMs < 60_000 ||
    fullReconcileIntervalMs > 30 * 24 * 60 * 60 * 1000
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid maintenance schedule interval',
    );
  }
  if (options.signal?.aborted) {
    return;
  }

  const controller = new AbortController();
  const signal = options.signal
    ? AbortSignal.any([options.signal, controller.signal])
    : controller.signal;
  const durableReconciliation = Boolean(
    catalog.listMaintenanceChangesPage &&
      catalog.markMaintenanceChangesProcessed &&
      catalog.completeTaskAndEnqueueTask,
  );
  if (durableReconciliation) {
    await ensureMaintenanceReconcileTask(catalog, fullReconcileIntervalMs);
  } else {
    await reconcileCatalogMaintenance(catalog, signal);
  }
  const scheduler = scheduleLoop(
    catalog,
    checkIntervalMs,
    fullReconcileIntervalMs,
    durableReconciliation,
    signal,
  ).finally(() => controller.abort());
  const worker = runCatalogTaskWorker(
    catalog,
    (task, taskSignal) => task.type === catalogMaintenanceReconcileTaskType
      ? reconcileCatalogMaintenance(catalog, taskSignal)
      : processMaintenanceTask(catalog, task, taskSignal),
    {
      ...options,
      signal,
      taskTypes: [
        catalogMaintenanceTaskType,
        catalogMaintenanceReconcileTaskType,
      ],
      onTaskSuccess: (task) => task.type === catalogMaintenanceReconcileTaskType
        ? nextMaintenanceReconcileTask(fullReconcileIntervalMs)
        : nextMaintenanceTask(catalog, task),
      onTaskError: async (task, error) => {
        const stored = await catalog.getTask(task.id);
        if (stored?.status === 'failed') {
          const nextTask = task.type === catalogMaintenanceReconcileTaskType
            ? nextMaintenanceReconcileTask(checkIntervalMs)
            : await nextMaintenanceTask(catalog, task);
          if (nextTask) {
            await catalog.enqueueTask(nextTask);
          }
        }
        await options.onTaskError?.(task, error);
      },
    },
  ).finally(() => controller.abort());
  const results = await Promise.allSettled([scheduler, worker]);
  const failed = results.find((result) => result.status === 'rejected');
  if (failed?.status === 'rejected') {
    throw failed.reason;
  }
}

async function processMaintenanceTask(
  catalog: CatalogMaintenanceWorkerCatalog,
  task: CatalogTask,
  signal: AbortSignal,
): Promise<unknown> {
  if (task.type !== catalogMaintenanceTaskType) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE', 'Unsupported catalog maintenance task',
    );
  }
  const payload = record(task.payload);
  const type = normalizeMaintenancePolicyType(payload.policyType);
  const scope = normalizeMaintenancePolicyScope({
    type: 'table',
    identifier: payload.identifier,
  });
  if (scope.type !== 'table') {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Maintenance task requires a table identifier',
    );
  }
  const [policy] = (await catalog.getApplicableMaintenancePolicies(scope))
    .filter((candidate) => candidate.type === type);
  if (!policy?.enabled) {
    return { skipped: 'policy-disabled' };
  }
  signal.throwIfAborted();
  const table = await catalog.loadTable(scope.identifier, { signal });
  const now = Date.now();
  switch (type) {
    case 'system.snapshot-expiry': {
      const ageMs = optionalNumber(policy.config['max-snapshot-age-ms']);
      const retainLast = optionalNumber(
        policy.config['min-snapshots-to-keep'],
      );
      const cleanExpiredMetadata = policy.config['clean-expired-metadata'];
      const cleanupLevel = policy.config['cleanup-level'];
      if (cleanupLevel !== undefined && !isSnapshotCleanupLevel(cleanupLevel)) {
        throw new IcebergError(
          'INVALID_METADATA', 'Invalid stored snapshot cleanup level',
        );
      }
      if (
        cleanupLevel !== undefined && cleanupLevel !== 'none' &&
        !garbageCollectionEnabled(table)
      ) {
        return { skipped: 'gc-disabled' };
      }
      const updated = await table.expireSnapshots({
        ...(ageMs !== undefined && { olderThan: now - ageMs }),
        ...(retainLast !== undefined && { retainLast }),
        ...(typeof cleanExpiredMetadata === 'boolean' && {
          cleanExpiredMetadata,
        }),
        ...(cleanupLevel !== undefined && { cleanupLevel }),
        signal,
      });
      return { metadataLocation: updated.metadataLocation };
    }
    case 'system.orphan-file-removal': {
      const ageMs = numberSetting(
        policy.config['older-than-ms'], defaultOrphanFileAgeMs,
      );
      const dryRun = policy.config['dry-run'] !== false;
      if (!dryRun && !garbageCollectionEnabled(table)) {
        return { skipped: 'gc-disabled' };
      }
      const result = await table.removeOrphanFiles({
        olderThan: now - ageMs,
        dryRun,
        trustedLocation: table.metadata.location,
        signal,
      });
      return result;
    }
    case 'system.data-compaction': {
      const targetFileSizeBytes = optionalNumber(
        policy.config['target-file-size-bytes'],
      );
      const minInputFiles = optionalNumber(
        policy.config['min-input-files'],
      );
      const maxFilesToRewrite = optionalNumber(
        policy.config['max-files-to-rewrite'],
      );
      const updated = await table.compact({
        ...(targetFileSizeBytes !== undefined && {
          targetFileSizeBytes,
        }),
        selection: {
          ...(minInputFiles !== undefined && { minInputFiles }),
          ...(maxFilesToRewrite !== undefined && { maxFilesToRewrite }),
        },
        signal,
      });
      return { metadataLocation: updated.metadataLocation };
    }
  }
}

async function nextMaintenanceTask(
  catalog: CatalogMaintenanceWorkerCatalog,
  task: CatalogTask,
): Promise<EnqueueCatalogTask | undefined> {
  if (task.type !== catalogMaintenanceTaskType) {
    return;
  }
  const payload = record(task.payload);
  const type = normalizeMaintenancePolicyType(payload.policyType);
  const scope = normalizeMaintenancePolicyScope({
    type: 'table',
    identifier: payload.identifier,
  });
  if (
    scope.type !== 'table' ||
    (catalog.tableExists && !(await catalog.tableExists(scope.identifier)))
  ) {
    return;
  }
  const [policy] = (await catalog.getApplicableMaintenancePolicies(scope))
    .filter((candidate) => candidate.type === type);
  if (!policy?.enabled) {
    return;
  }
  const intervalMs = numberSetting(
    policy.config['interval-ms'], defaultMaintenanceIntervalMs,
  );
  return {
    type: catalogMaintenanceTaskType,
    payload: { identifier: scope.identifier, policyType: type },
    availableAt: Date.now() + intervalMs,
    dedupeKey: maintenanceDedupeKey(type, scope.identifier),
  };
}

function nextMaintenanceReconcileTask(
  intervalMs: number,
  now = Date.now(),
): EnqueueCatalogTask {
  return {
    type: catalogMaintenanceReconcileTaskType,
    payload: {},
    availableAt: now + intervalMs,
    dedupeKey: 'maintenance:reconcile',
  };
}

async function ensureMaintenanceReconcileTask(
  catalog: CatalogMaintenanceWorkerCatalog,
  intervalMs: number,
): Promise<void> {
  const dedupeKey = 'maintenance:reconcile';
  const latest = await catalog.getLatestTaskByDedupeKey(dedupeKey);
  const now = Date.now();
  if (
    latest && (latest.status === 'queued' || latest.status === 'running' ||
      (latest.status === 'succeeded' &&
        now - latest.updatedAt < intervalMs))
  ) {
    return;
  }
  await catalog.enqueueTask({
    type: catalogMaintenanceReconcileTaskType,
    payload: {},
    availableAt: now,
    dedupeKey,
  });
}

function optionalNumber(value: unknown): number | undefined {
  if (value === undefined) {
    return;
  }
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid stored maintenance policy number',
    );
  }
  return value;
}

function garbageCollectionEnabled(table: LocalTable): boolean {
  return (table.metadata.properties?.[GC_ENABLED] ?? 'true').toLowerCase() ===
    'true';
}

function record(value: unknown): Record<string, unknown> {
  if (!isRecord(value)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid maintenance task');
  }
  return value;
}

function isSnapshotCleanupLevel(
  value: unknown,
): value is SnapshotCleanupLevel {
  return value === 'none' || value === 'metadata-only' || value === 'all';
}

async function scheduleLoop(
  catalog: CatalogMaintenanceWorkerCatalog,
  intervalMs: number,
  fullReconcileIntervalMs: number,
  durableReconciliation: boolean,
  signal: AbortSignal,
): Promise<void> {
  while (!signal.aborted) {
    await waitForSchedule(intervalMs, signal);
    if (!signal.aborted) {
      const tracked = await reconcileTrackedCatalogMaintenance(catalog, signal);
      if (!durableReconciliation || !tracked) {
        await reconcileCatalogMaintenance(catalog, signal);
      } else {
        await ensureMaintenanceReconcileTask(
          catalog, fullReconcileIntervalMs,
        );
      }
    }
  }
}

function waitForSchedule(
  delayMs: number,
  signal: AbortSignal,
): Promise<void> {
  if (signal.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const timer = setTimeout(finish, delayMs);
    const abort = () => {
      clearTimeout(timer);
      finish();
    };
    function finish() {
      signal.removeEventListener('abort', abort);
      resolve();
    }
    signal.addEventListener('abort', abort, { once: true });
  });
}
