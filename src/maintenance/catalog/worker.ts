import { IcebergError } from '../../errors.js';
import { isRecord } from '../../metadata/schema/values.js';
import type {
  CatalogMaintenancePolicyScope,
  CatalogMaintenancePolicyStore,
}
  from '../../catalog/sql/maintenance/policies.js';
import {
  defaultMaintenanceIntervalMs,
  normalizeMaintenancePolicyScope,
  normalizeMaintenancePolicyType,
} from '../../catalog/sql/maintenance/policies.js';
import type { Namespace, TableIdentifier } from '../../catalog/types.js';
import type {
  CatalogTask,
  CatalogTaskQueue,
  EnqueueCatalogTask,
} from '../../catalog/sql/tasks/index.js';
import type {
  CatalogMaintenanceChangeStore,
} from '../../catalog/sql/maintenance/changes.js';
import type { LocalTable } from '../../table/local-table.js';
import {
  runCatalogTaskWorker,
} from '../tasks/worker.js';
import type { CatalogTaskWorkerOptions } from '../tasks/worker.js';
import {
  catalogMaintenanceReconcileTaskType,
  catalogMaintenanceTaskType,
  defaultMaintenanceFullReconcileIntervalMs,
  defaultMaintenanceScheduleCheckIntervalMs,
} from './constants.js';
import {
  maintenanceDedupeKey,
  numberSetting,
  reconcileCatalogMaintenance,
  reconcileTrackedCatalogMaintenance,
} from './scheduler.js';
import {
  processDataCompaction,
  processDanglingDeleteRemoval,
  processEqualityDeleteConversion,
  processManifestRewrite,
  processOrphanFileRemoval,
  processPositionDeleteRewrite,
  processSnapshotExpiry,
} from './operations.js';

type TableMaintenancePolicyScope = Extract<
  CatalogMaintenancePolicyScope,
  { type: 'table' }
>;

function tableMaintenanceScope(identifier: unknown):
  TableMaintenancePolicyScope {
  const scope = normalizeMaintenancePolicyScope({ type: 'table', identifier });
  if (scope.type !== 'table') {
    throw new IcebergError(
      'INTERNAL_ERROR', 'Expected a table maintenance policy scope',
    );
  }
  return scope;
}

export { reconcileCatalogMaintenance }
  from './scheduler.js';

export { catalogMaintenanceTaskType } from './constants.js';
export {
  catalogMaintenanceReconcileTaskType,
} from './constants.js';
export {
  defaultMaintenanceFullReconcileIntervalMs,
  defaultMaintenanceScheduleCheckIntervalMs,
} from './constants.js';

export interface CatalogMaintenanceWorkerCatalog extends
  CatalogTaskQueue, CatalogMaintenancePolicyStore,
  Partial<CatalogMaintenanceChangeStore> {
  listNamespaces(
    parent?: Namespace,
    options?: { signal?: AbortSignal },
  ): Namespace[] | Promise<Namespace[]>;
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
  const scope = tableMaintenanceScope(payload.identifier);
  const [policy] = (await catalog.getApplicableMaintenancePolicies(scope))
    .filter((candidate) => candidate.type === type);
  if (!policy?.enabled) {
    return { skipped: 'policy-disabled' };
  }
  signal.throwIfAborted();
  const table = await catalog.loadTable(scope.identifier, { signal });
  const now = Date.now();
  switch (type) {
    case 'system.snapshot-expiry':
      return processSnapshotExpiry(table, policy.config, signal, now);
    case 'system.orphan-file-removal':
      return processOrphanFileRemoval(table, policy.config, signal, now);
    case 'system.data-compaction':
      return processDataCompaction(table, policy.config, signal);
    case 'system.manifest-rewrite':
      return processManifestRewrite(table, policy.config, signal);
    case 'system.position-delete-rewrite':
      return processPositionDeleteRewrite(table, policy.config, signal);
    case 'system.equality-delete-conversion':
      return processEqualityDeleteConversion(table, signal);
    case 'system.dangling-delete-removal':
      return processDanglingDeleteRemoval(table, signal);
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
  const scope = tableMaintenanceScope(payload.identifier);
  if (catalog.tableExists && !(await catalog.tableExists(scope.identifier))) {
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

function record(value: unknown): Record<string, unknown> {
  if (!isRecord(value)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid maintenance task');
  }
  return value;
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
