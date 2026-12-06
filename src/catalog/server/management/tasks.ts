import { catalogError } from '../../errors.js';
import {
  defaultTaskPageSize,
  isTaskStatus,
} from '../../sql/tasks/index.js';
import type {
  CatalogTask,
  CatalogTaskQueueStats,
  CatalogTaskStatus,
} from '../../sql/tasks/index.js';
import type {
  IcebergRestManagementHandlerOptions,
  ManagementAction,
} from './types.js';
import { readJson } from '../rest/transport/json.js';
import { noContent } from '../rest/transport/protocol.js';
import {
  jsonResponse,
  optionalString,
  pathComponent,
} from './wire.js';
import {
  authorizeWarehouse,
  loadWarehouseCatalog,
  requireWarehouse,
} from './warehouse.js';
import { parseManagementPageSize } from './page-size.js';

export async function routeTaskManagement(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  method: string,
  parts: string[],
  maxRequestBytes: number,
  actionState: { value: ManagementAction },
): Promise<Response | undefined> {
  if (parts[0] !== 'warehouse' || parts[2] !== 'tasks') {
    return;
  }
  if (parts.length === 3 && method === 'GET') {
    actionState.value = 'task.list';
    return listTasks(options, request, pathComponent(parts, 1));
  }
  if (parts.length === 3 && method === 'POST') {
    actionState.value = 'task.create';
    return enqueueTask(
      options, request, maxRequestBytes, pathComponent(parts, 1),
    );
  }
  if (
    parts.length === 4 && parts[3] === 'stats' && method === 'GET'
  ) {
    actionState.value = 'task.stats';
    return taskStats(options, request, pathComponent(parts, 1));
  }
  if (parts.length === 4 && method === 'GET') {
    actionState.value = 'task.read';
    return getTask(
      options,
      request,
      pathComponent(parts, 1),
      pathComponent(parts, 3),
    );
  }
  if (
    parts.length === 5 && parts[4] === 'cancel' && method === 'POST'
  ) {
    actionState.value = 'task.cancel';
    return cancelTask(
      options,
      request,
      pathComponent(parts, 1),
      pathComponent(parts, 3),
    );
  }
}

async function taskStats(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  warehouseId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(options, request, 'task.stats', warehouse);
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.getTaskQueueStats) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Task queue statistics are not available',
    );
  }
  return jsonResponse(taskQueueStatsJson(
    await catalog.getTaskQueueStats(),
  ));
}

async function listTasks(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  warehouseId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(options, request, 'task.list', warehouse);
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.listTasksPage) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Task listing is not available',
    );
  }
  const url = new URL(request.url);
  const pageSize = parseManagementPageSize(
    url.searchParams.get('pageSize'),
    'Invalid task page size',
    defaultTaskPageSize,
  );
  const statusValue = url.searchParams.get('status');
  const status = statusValue === null ? undefined : parseStatus(statusValue);
  const page = await catalog.listTasksPage({
    pageToken: url.searchParams.get('pageToken') ?? '',
    pageSize,
    ...(status !== undefined && { status }),
  });
  return jsonResponse({
    tasks: page.values.map(taskJson),
    'next-page-token': page.nextPageToken,
  });
}

async function enqueueTask(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  maxRequestBytes: number,
  warehouseId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(options, request, 'task.create', warehouse);
  const body = await readJson(request, maxRequestBytes);
  if (body.type !== 'deleted-tabular.purge-expired') {
    throw catalogError(
      'INVALID_ARGUMENT', 'Unsupported catalog task type',
    );
  }
  const limit = Number(body.limit ?? 100);
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1000) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid purge batch limit');
  }
  const dedupeKey = optionalString(body['dedupe-key'], 'task dedupe key');
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.enqueueTask) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Task queue is not available',
    );
  }
  const queued = await catalog.enqueueTask({
    type: 'deleted-tabular.purge-expired',
    payload: { limit },
    ...(dedupeKey !== undefined && { dedupeKey }),
  });
  return jsonResponse({
    task: taskJson(queued.task),
    created: queued.created,
  }, 202);
}

async function getTask(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  warehouseId: string,
  taskId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(options, request, 'task.read', warehouse);
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.getTask) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Task lookup is not available',
    );
  }
  const task = await catalog.getTask(taskId);
  if (!task) {
    throw catalogError('CATALOG_NOT_FOUND', 'Catalog task not found');
  }
  return jsonResponse(taskJson(task));
}

async function cancelTask(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  warehouseId: string,
  taskId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(options, request, 'task.cancel', warehouse);
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.cancelTask) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Task cancellation is not available',
    );
  }
  if (!catalog.getTask) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Task lookup is not available',
    );
  }
  if (!(await catalog.getTask(taskId))) {
    throw catalogError('CATALOG_NOT_FOUND', 'Catalog task not found');
  }
  if (!(await catalog.cancelTask(taskId))) {
    throw catalogError(
      'COMMIT_CONFLICT', 'Only queued catalog tasks can be cancelled',
    );
  }
  return noContent();
}

function taskJson(task: CatalogTask): Record<string, unknown> {
  return {
    'task-id': task.id,
    'catalog-name': task.catalogName,
    type: task.type,
    status: task.status,
    payload: task.payload,
    ...(task.result !== undefined && { result: task.result }),
    ...(task.error !== undefined && { error: task.error }),
    attempts: task.attempts,
    'max-attempts': task.maxAttempts,
    'available-at': new Date(task.availableAt).toISOString(),
    'created-at': new Date(task.createdAt).toISOString(),
    'updated-at': new Date(task.updatedAt).toISOString(),
    ...(task.workerId !== undefined && { 'worker-id': task.workerId }),
    ...(task.leaseExpiresAt !== undefined && {
      'lease-expires-at': new Date(task.leaseExpiresAt).toISOString(),
    }),
  };
}

function taskQueueStatsJson(
  stats: CatalogTaskQueueStats,
): Record<string, unknown> {
  return {
    'catalog-name': stats.catalogName,
    'sampled-at': new Date(stats.sampledAt).toISOString(),
    queued: stats.queued,
    ready: stats.ready,
    running: stats.running,
    succeeded: stats.succeeded,
    failed: stats.failed,
    cancelled: stats.cancelled,
    ...(stats.oldestReadyAt !== undefined && {
      'oldest-ready-at': new Date(stats.oldestReadyAt).toISOString(),
    }),
    'by-type': stats.byType.map((value) => ({
      type: value.type,
      queued: value.queued,
      ready: value.ready,
      running: value.running,
      succeeded: value.succeeded,
      failed: value.failed,
      cancelled: value.cancelled,
      ...(value.oldestReadyAt !== undefined && {
        'oldest-ready-at': new Date(value.oldestReadyAt).toISOString(),
      }),
    })),
  };
}

function parseStatus(value: string): CatalogTaskStatus {
  if (!isTaskStatus(value)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid task status filter');
  }
  return value;
}
