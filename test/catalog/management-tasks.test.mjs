import assert from 'node:assert/strict';
import { test } from 'node:test';
import { routeTaskManagement } from
  '../../dist/catalog/server/management/tasks.js';

const warehouseId = 'warehouse-1';

function task(fields = {}) {
  return {
    id: 'task-1',
    catalogName: warehouseId,
    type: 'deleted-tabular.purge-expired',
    status: 'queued',
    payload: { limit: 10 },
    attempts: 0,
    maxAttempts: 3,
    availableAt: 1,
    createdAt: 1,
    updatedAt: 1,
    ...fields,
  };
}

function fixture({ catalog = {}, missingWarehouse = false } = {}) {
  const calls = { actions: [], authorization: [] };
  const options = {
    registry: {
      async getWarehouse(id) {
        return missingWarehouse ? undefined : {
          id,
          projectId: 'project-1',
          name: 'warehouse',
          catalogName: id,
        };
      },
    },
    loadWarehouseCatalog: async () => catalog,
    async authorize(context) {
      calls.authorization.push(context);
      return true;
    },
  };
  const actionState = { value: 'none' };

  return {
    calls,
    actionState,
    async route(path, method = 'GET', body) {
      const headers = new Headers();
      const init = { method, headers };
      if (body !== undefined) {
        headers.set('content-type', 'application/json');
        init.body = JSON.stringify(body);
      }
      const request = new Request('http://catalog.invalid' + path, init);
      const parts = new URL(request.url).pathname.split('/').filter(Boolean);
      const response = await routeTaskManagement(
        options, request, method, parts, 4096, actionState,
      );
      calls.actions.push(actionState.value);
      return response;
    },
  };
}

async function rejects(route, path, method, body, icebergCode) {
  await assert.rejects(route(path, method, body), { icebergCode });
}

test('lists task pages with default and explicit filters', async () => {
  const queries = [];
  const value = fixture({
    catalog: {
      async listTasksPage(query) {
        queries.push(query);
        return { values: [], nextPageToken: null };
      },
    },
  });

  assert.equal((await value.route(`/warehouse/${warehouseId}/tasks`)).status,
    200);
  assert.deepEqual(queries[0], { pageToken: '', pageSize: 100 });
  assert.equal((await value.route(
    `/warehouse/${warehouseId}/tasks?pageSize=8&pageToken=next&status=failed`,
  )).status, 200);
  assert.deepEqual(queries[1], {
    pageToken: 'next',
    pageSize: 8,
    status: 'failed',
  });
  await rejects(value.route,
    `/warehouse/${warehouseId}/tasks?status=unknown`, 'GET', undefined,
    'INVALID_ARGUMENT');
  assert.deepEqual(value.calls.actions.slice(0, 2), ['task.list', 'task.list']);
});

test('serializes optional task fields and queue statistics', async () => {
  const fullTask = task({
    result: { purged: 2 },
    error: 'partial failure',
    workerId: 'worker-1',
    leaseExpiresAt: 2,
  });
  const value = fixture({
    catalog: {
      async getTask() { return fullTask; },
      async getTaskQueueStats() {
        return {
          catalogName: warehouseId,
          sampledAt: 1,
          queued: 1,
          ready: 1,
          running: 0,
          succeeded: 0,
          failed: 0,
          cancelled: 0,
          oldestReadyAt: 1,
          byType: [{
            type: fullTask.type,
            queued: 1,
            ready: 1,
            running: 0,
            succeeded: 0,
            failed: 0,
            cancelled: 0,
            oldestReadyAt: 2,
          }],
        };
      },
    },
  });

  const response = await value.route(
    `/warehouse/${warehouseId}/tasks/${fullTask.id}`,
  );
  const output = await response.json();
  assert.deepEqual(output.result, { purged: 2 });
  assert.equal(output.error, 'partial failure');
  assert.equal(output['worker-id'], 'worker-1');
  assert.equal(output['lease-expires-at'], new Date(2).toISOString());

  const stats = await value.route(`/warehouse/${warehouseId}/tasks/stats`);
  assert.equal(stats.status, 200);
  assert.equal((await stats.json())['oldest-ready-at'],
    new Date(1).toISOString());
  assert.deepEqual(value.calls.actions.slice(-2), ['task.read', 'task.stats']);
});

test('validates task creation and applies default queue options', async () => {
  const enqueued = [];
  const queuedTask = task({ result: { purged: 0 } });
  const value = fixture({
    catalog: {
      async enqueueTask(input) {
        enqueued.push(input);
        return { task: queuedTask, created: true };
      },
    },
  });

  const created = await value.route(
    `/warehouse/${warehouseId}/tasks`,
    'POST',
    { type: 'deleted-tabular.purge-expired' },
  );
  assert.equal(created.status, 202);
  assert.deepEqual(enqueued[0], {
    type: 'deleted-tabular.purge-expired',
    payload: { limit: 100 },
  });

  await value.route(`/warehouse/${warehouseId}/tasks`, 'POST', {
    type: 'deleted-tabular.purge-expired',
    limit: 25,
    'dedupe-key': 'daily',
  });
  assert.deepEqual(enqueued[1], {
    type: 'deleted-tabular.purge-expired',
    payload: { limit: 25 },
    dedupeKey: 'daily',
  });

  await rejects(value.route, `/warehouse/${warehouseId}/tasks`, 'POST', {},
    'INVALID_ARGUMENT');
  for (const limit of [0, 1001, 'not-a-number']) {
    await rejects(value.route, `/warehouse/${warehouseId}/tasks`, 'POST', {
      type: 'deleted-tabular.purge-expired',
      limit,
    }, 'INVALID_ARGUMENT');
  }
});

test('reports unavailable and missing task queue operations', async () => {
  const empty = fixture();
  await rejects(empty.route,
    `/warehouse/${warehouseId}/tasks`, 'GET', undefined,
    'UNSUPPORTED_FEATURE');
  await rejects(empty.route,
    `/warehouse/${warehouseId}/tasks/stats`, 'GET', undefined,
    'UNSUPPORTED_FEATURE');
  await rejects(empty.route,
    `/warehouse/${warehouseId}/tasks/task-1`, 'GET', undefined,
    'UNSUPPORTED_FEATURE');
  await rejects(empty.route,
    `/warehouse/${warehouseId}/tasks/task-1/cancel`, 'POST', undefined,
    'UNSUPPORTED_FEATURE');

  const noEnqueue = fixture();
  await rejects(noEnqueue.route, `/warehouse/${warehouseId}/tasks`, 'POST', {
    type: 'deleted-tabular.purge-expired',
  }, 'UNSUPPORTED_FEATURE');

  const noLookup = fixture({
    catalog: { async cancelTask() { return true; } },
  });
  await rejects(noLookup.route,
    `/warehouse/${warehouseId}/tasks/task-1/cancel`, 'POST', undefined,
    'UNSUPPORTED_FEATURE');

  const missing = fixture({
    catalog: {
      async getTask() { return undefined; },
      async cancelTask() { return true; },
    },
  });
  await rejects(missing.route,
    `/warehouse/${warehouseId}/tasks/task-1`, 'GET', undefined,
    'CATALOG_NOT_FOUND');
  await rejects(missing.route,
    `/warehouse/${warehouseId}/tasks/task-1/cancel`, 'POST', undefined,
    'CATALOG_NOT_FOUND');

  const conflict = fixture({
    catalog: {
      async getTask() { return task(); },
      async cancelTask() { return false; },
    },
  });
  await rejects(conflict.route,
    `/warehouse/${warehouseId}/tasks/task-1/cancel`, 'POST', undefined,
    'COMMIT_CONFLICT');

  const cancelled = fixture({
    catalog: {
      async getTask() { return task(); },
      async cancelTask() { return true; },
    },
  });
  assert.equal((await cancelled.route(
    `/warehouse/${warehouseId}/tasks/task-1/cancel`, 'POST',
  )).status, 204);
});

test('returns undefined for other routes and missing warehouses', async () => {
  const value = fixture();
  assert.equal(await value.route('/warehouse/w1/other'), undefined);
  assert.equal(await value.route('/warehouse/w1/tasks', 'PUT'), undefined);

  const missing = fixture({ missingWarehouse: true });
  await rejects(missing.route, `/warehouse/${warehouseId}/tasks`, 'GET',
    undefined, 'CATALOG_NOT_FOUND');
});
