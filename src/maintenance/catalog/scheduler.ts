import { requiredValue } from '../../required-value.js';
import { createHash } from 'node:crypto';
import { hasErrorCode, IcebergError } from '../../errors.js';
import type {
  CatalogMaintenancePolicyScope,
  CatalogMaintenancePolicyType,
} from '../../catalog/sql/maintenance/policies.js';
import { defaultMaintenanceIntervalMs }
  from '../../catalog/sql/maintenance/policies.js';
import type { Namespace, TableIdentifier } from '../../catalog/types.js';
import {
  defaultMaintenanceChangePageSize,
} from '../../catalog/sql/maintenance/changes.js';
import type {
  CatalogMaintenanceChange,
  CatalogMaintenanceChangePage,
} from '../../catalog/sql/maintenance/changes.js';
import type {
  CatalogMaintenanceWorkerCatalog,
} from './worker.js';
import { catalogMaintenanceTaskType } from './constants.js';

const pageSize = 500;
const maintenancePolicyTypes: readonly CatalogMaintenancePolicyType[] = [
  'system.snapshot-expiry',
  'system.orphan-file-removal',
  'system.data-compaction',
  'system.manifest-rewrite',
  'system.position-delete-rewrite',
  'system.equality-delete-conversion',
  'system.dangling-delete-removal',
];

export async function reconcileCatalogMaintenance(
  catalog: CatalogMaintenanceWorkerCatalog,
  signal?: AbortSignal,
  now = Date.now(),
): Promise<number> {
  signal?.throwIfAborted();
  if (!Number.isSafeInteger(now) || now < 0) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid maintenance time');
  }
  let scheduled = 0;
  for await (const identifier of catalogTables(catalog, signal)) {
    signal?.throwIfAborted();
    scheduled += await reconcileTableMaintenance(
      catalog, identifier, signal, now,
    );
  }
  return scheduled;
}

export async function reconcileTrackedCatalogMaintenance(
  catalog: CatalogMaintenanceWorkerCatalog,
  signal?: AbortSignal,
): Promise<boolean> {
  const {
    listMaintenanceChangesPage,
    markMaintenanceChangesProcessed,
  } = catalog;
  if (
    !listMaintenanceChangesPage || !markMaintenanceChangesProcessed
  ) {
    return false;
  }
  signal?.throwIfAborted();
  let afterChangeId = 0;
  for (;;) {
    signal?.throwIfAborted();
    const page: CatalogMaintenanceChangePage =
      await listMaintenanceChangesPage.call(catalog, {
        afterChangeId,
        pageSize: defaultMaintenanceChangePageSize,
        ...(signal !== undefined && { signal }),
      });
    if (!page.values.length) {
      return true;
    }
    for (const change of page.values) {
      signal?.throwIfAborted();
      await reconcileMaintenanceChange(catalog, change, signal);
    }
    const processedIds = page.values.map((change) => change.id);
    const last = requiredValue(
      page.values.at(-1),
      "reconcileTrackedCatalogMaintenance lookup result",
    );
    await markMaintenanceChangesProcessed.call(catalog, processedIds);
    afterChangeId = last.id;
    if (page.nextChangeId === null) {
      return true;
    }
  }
}

async function reconcileMaintenanceChange(
  catalog: CatalogMaintenanceWorkerCatalog,
  change: CatalogMaintenanceChange,
  signal?: AbortSignal,
): Promise<void> {
  if (change.type === 'table-deleted') {
    if (
      catalog.tableExists &&
      await catalog.tableExists(change.identifier)
    ) {
      return;
    }
    for (const type of maintenancePolicyTypes) {
      const latest = await catalog.getLatestTaskByDedupeKey(
        maintenanceDedupeKey(type, change.identifier),
      );
      if (latest?.status === 'queued') {
        await catalog.cancelTask(latest.id);
      }
    }
    return;
  }
  if (change.type === 'table') {
    if (
      catalog.tableExists &&
      !(await catalog.tableExists(change.identifier))
    ) {
      return;
    }
    await reconcileTableMaintenance(catalog, change.identifier, signal);
    return;
  }
  for await (const identifier of tablesInPolicyScope(
    catalog, change.scope, signal,
  )) {
    signal?.throwIfAborted();
    await reconcileTableMaintenance(
      catalog, identifier, signal, Date.now(), true,
    );
  }
}

async function reconcileTableMaintenance(
  catalog: CatalogMaintenanceWorkerCatalog,
  identifier: TableIdentifier,
  signal?: AbortSignal,
  now = Date.now(),
  policyChanged = false,
): Promise<number> {
  signal?.throwIfAborted();
  const scope: CatalogMaintenancePolicyScope = { type: 'table', identifier };
  const policies = await catalog.getApplicableMaintenancePolicies(scope);
  let scheduled = 0;
  for (const policy of policies) {
    signal?.throwIfAborted();
    const dedupeKey = maintenanceDedupeKey(policy.type, identifier);
    let latest = await catalog.getLatestTaskByDedupeKey(dedupeKey);
    if (policyChanged && latest?.status === 'queued') {
      await catalog.cancelTask(latest.id);
      latest = undefined;
    }
    if (!policy.enabled) {
      continue;
    }
    const intervalMs = numberSetting(
      policy.config['interval-ms'], defaultMaintenanceIntervalMs,
    );
    if (
      latest && (latest.status === 'queued' || latest.status === 'running' ||
        (latest.updatedAt >= policy.updatedAt &&
          now - latest.updatedAt < intervalMs))
    ) {
      continue;
    }
    const result = await catalog.enqueueTask({
      type: catalogMaintenanceTaskType,
      payload: { identifier, policyType: policy.type },
      availableAt: now,
      dedupeKey,
    });
    if (result.created) {
      scheduled++;
    }
  }
  return scheduled;
}

async function* tablesInPolicyScope(
  catalog: CatalogMaintenanceWorkerCatalog,
  scope: CatalogMaintenancePolicyScope,
  signal?: AbortSignal,
): AsyncGenerator<TableIdentifier, void, unknown> {
  signal?.throwIfAborted();
  if (scope.type === 'warehouse' || (
    scope.type === 'namespace' && scope.namespace.length === 0
  )) {
    yield* catalogTables(catalog, signal);
    return;
  }
  if (scope.type === 'table') {
    if (!catalog.tableExists || await catalog.tableExists(scope.identifier)) {
      yield scope.identifier;
    }
    return;
  }
  try {
    yield* tablesInNamespace(catalog, scope.namespace, signal);
    yield* childNamespaces(catalog, scope.namespace, signal);
  } catch (error) {
    if (!hasErrorCode(error, 'CATALOG_NOT_FOUND')) {
      throw error;
    }
  }
}

async function* catalogTables(
  catalog: CatalogMaintenanceWorkerCatalog,
  signal?: AbortSignal,
): AsyncGenerator<TableIdentifier, void, unknown> {
  const root: Namespace = [];
  yield* tablesInNamespace(catalog, root, signal);
  yield* childNamespaces(catalog, root, signal);
}

async function* childNamespaces(
  catalog: CatalogMaintenanceWorkerCatalog,
  parent: Namespace,
  signal?: AbortSignal,
): AsyncGenerator<TableIdentifier, void, unknown> {
  for await (const namespace of namespacePages(catalog, parent, signal)) {
    signal?.throwIfAborted();
    yield* tablesInNamespace(catalog, namespace, signal);
    yield* childNamespaces(catalog, namespace, signal);
  }
}

async function* tablesInNamespace(
  catalog: CatalogMaintenanceWorkerCatalog,
  namespace: Namespace,
  signal?: AbortSignal,
): AsyncGenerator<TableIdentifier, void, unknown> {
  for await (const identifier of tablePages(catalog, namespace, signal)) {
    signal?.throwIfAborted();
    yield identifier;
  }
}

async function* namespacePages(
  catalog: CatalogMaintenanceWorkerCatalog,
  parent: Namespace,
  signal?: AbortSignal,
): AsyncGenerator<Namespace, void, unknown> {
  if (!catalog.listNamespacesPage) {
    for (const namespace of await catalog.listNamespaces(
      parent,
      signal === undefined ? undefined : { signal },
    )) {
      yield namespace;
    }
    return;
  }
  let pageToken = '';
  const seen = new Set<string>();
  do {
    signal?.throwIfAborted();
    const page = await catalog.listNamespacesPage(parent, {
      pageToken,
      pageSize,
      ...(signal !== undefined && { signal }),
    });
    for (const namespace of page.values) {
      yield namespace;
    }
    pageToken = nextPageToken(page.nextPageToken, seen);
  } while (pageToken);
}

async function* tablePages(
  catalog: CatalogMaintenanceWorkerCatalog,
  namespace: Namespace,
  signal?: AbortSignal,
): AsyncGenerator<TableIdentifier, void, unknown> {
  if (!catalog.listTablesPage) {
    for (const identifier of await catalog.listTables(
      namespace,
      signal === undefined ? undefined : { signal },
    )) {
      yield identifier;
    }
    return;
  }
  let pageToken = '';
  const seen = new Set<string>();
  do {
    signal?.throwIfAborted();
    const page = await catalog.listTablesPage(namespace, {
      pageToken,
      pageSize,
      ...(signal !== undefined && { signal }),
    });
    for (const identifier of page.values) {
      yield identifier;
    }
    pageToken = nextPageToken(page.nextPageToken, seen);
  } while (pageToken);
}

function nextPageToken(
  value: string | null,
  seen: Set<string>,
): string {
  if (value === null) {
    return '';
  }
  if (!value || seen.has(value)) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid maintenance listing page token',
    );
  }
  seen.add(value);
  return value;
}

export function maintenanceDedupeKey(
  type: CatalogMaintenancePolicyType,
  identifier: TableIdentifier,
): string {
  const hash = createHash('sha256')
    .update(JSON.stringify([type, identifier.namespace, identifier.name]))
    .digest('hex');
  return 'maintenance:' + hash;
}

export function numberSetting(value: unknown, fallback: number): number {
  if (value === undefined) {
    return fallback;
  }
  return storedMaintenancePolicyNumber(value);
}

export function storedMaintenancePolicyNumber(value: unknown): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid stored maintenance policy number',
    );
  }
  return value;
}
