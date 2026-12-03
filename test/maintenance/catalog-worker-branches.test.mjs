import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  catalogMaintenanceReconcileTaskType,
  catalogMaintenanceTaskType,
  runCatalogMaintenanceWorker,
} from '../../dist/maintenance/catalog/worker.js';

const identifier = { namespace: ['team'], name: 'events' };
const policyType = 'system.snapshot-expiry';
const maintenanceTask = {
  id: 'maintenance-task',
  type: catalogMaintenanceTaskType,
  payload: { identifier, policyType },
};
const reconcileTask = {
  id: 'reconcile-task',
  type: catalogMaintenanceReconcileTaskType,
  payload: {},
};

function catalogFor({ task, controller, latest, exists } = {}) {
  const events = [];
  let claimed = false;
  const catalog = {
    async listNamespaces() {
      events.push(['list-namespaces']);
      return [];
    },
    async listTables() {
      events.push(['list-tables']);
      return [];
    },
    async getApplicableMaintenancePolicies() {
      return [{
        type: policyType,
        enabled: false,
        config: {},
        appliedAt: 'table',
        policyId: 'snapshot-policy',
        updatedAt: 0,
      }];
    },
    async getLatestTaskByDedupeKey(key) {
      events.push(['latest', key]);
      return latest;
    },
    async enqueueTask(value) {
      events.push(['enqueue', value]);
    },
    async claimTask(...args) {
      events.push(['claim', ...args]);
      if (claimed) {
        return;
      }
      claimed = true;
      return task;
    },
    async completeTask(...args) {
      events.push(['complete', ...args]);
      controller?.abort();
      return true;
    },
    async failTask(...args) {
      events.push(['fail', ...args]);
      controller?.abort();
    },
    async getTask() { return { status: 'failed' }; },
    ...(exists !== undefined && {
      async tableExists() { events.push(['exists']); return exists; },
    }),
  };
  return { catalog, events };
}

test('rejects maintenance worker interval values outside supported bounds',
  async () => {
    const invalid = [
      { scheduleCheckIntervalMs: 999 },
      { scheduleCheckIntervalMs: 86_400_001 },
      { scheduleCheckIntervalMs: 1.5 },
      { fullReconcileIntervalMs: 59_999 },
      { fullReconcileIntervalMs: 30 * 24 * 60 * 60 * 1000 + 1 },
      { fullReconcileIntervalMs: Number.NaN },
    ];
    for (const options of invalid) {
      await assert.rejects(
        runCatalogMaintenanceWorker({}, options),
        { icebergCode: 'INVALID_ARGUMENT' },
      );
    }
  });

test('returns immediately when its signal was already aborted', async () => {
  const controller = new AbortController();
  controller.abort();
  await runCatalogMaintenanceWorker({}, { signal: controller.signal });
});

test('uses default intervals and exits after processing a missing table',
  async () => {
    const { catalog, events } = catalogFor({
      task: maintenanceTask,
      exists: false,
    });
    await runCatalogMaintenanceWorker(catalog, { idleTimeoutMs: 1000 });
    assert.ok(events.some(([kind]) => kind === 'claim'));
    assert.ok(events.some(([kind]) => kind === 'exists'));
    assert.ok(events.some(([kind]) => kind === 'complete'));
  });

test('does not duplicate queued, running, or recent reconcile tasks',
  async () => {
    const latestTasks = [
      { status: 'queued' },
      { status: 'running' },
      { status: 'succeeded', updatedAt: Date.now() },
    ];
    for (const latest of latestTasks) {
      const controller = new AbortController();
      const { catalog, events } = catalogFor({ latest, controller });
      catalog.claimTask = async () => {
        controller.abort();
        return undefined;
      };
      catalog.listMaintenanceChangesPage = async () => ({
        values: [],
        nextChangeId: null,
      });
      catalog.markMaintenanceChangesProcessed = async () => {};
      catalog.completeTaskAndEnqueueTask = async () => {};
      await runCatalogMaintenanceWorker(catalog, {
        signal: controller.signal,
        scheduleCheckIntervalMs: 1000,
        fullReconcileIntervalMs: 60_000,
      });
      assert.equal(events.some(([kind]) => kind === 'enqueue'), false);
    }
  });

test('enqueues stale reconciliation work and completes it atomically',
  async () => {
    const controller = new AbortController();
    const { catalog, events } = catalogFor({ task: reconcileTask, controller });
    catalog.listMaintenanceChangesPage = async () => ({
      values: [],
      nextChangeId: null,
    });
    catalog.markMaintenanceChangesProcessed = async () => {};
    catalog.completeTaskAndEnqueueTask = async (...args) => {
      events.push(['atomic-complete', ...args]);
      controller.abort();
    };

    await runCatalogMaintenanceWorker(catalog, {
      signal: controller.signal,
      scheduleCheckIntervalMs: 1000,
      fullReconcileIntervalMs: 60_000,
    });
    const enqueued = events.find(([kind]) => kind === 'enqueue');
    assert.equal(enqueued[1].dedupeKey, 'maintenance:reconcile');
    const completed = events.find(([kind]) => kind === 'atomic-complete');
    assert.equal(completed[1], reconcileTask.id);
    assert.equal(completed[4].dedupeKey, 'maintenance:reconcile');
  });

test('surfaces task queue failures after aborting its scheduler', async () => {
  const failure = new Error('claim failed');
  const { catalog } = catalogFor();
  catalog.claimTask = async () => { throw failure; };
  await assert.rejects(
    runCatalogMaintenanceWorker(catalog),
    (error) => error === failure,
  );
});

test('runs a scheduler pass before an external abort', async () => {
  const controller = new AbortController();
  const { catalog, events } = catalogFor({ controller });
  catalog.claimTask = async () => undefined;
  const run = runCatalogMaintenanceWorker(catalog, {
    signal: controller.signal,
    scheduleCheckIntervalMs: 1000,
    fullReconcileIntervalMs: 60_000,
  });
  setTimeout(() => controller.abort(), 1100);
  await run;
  assert.ok(events.filter(([kind]) => kind === 'list-namespaces').length >= 2);
});

test('uses tracked changes during durable scheduler passes', async () => {
  const controller = new AbortController();
  const { catalog, events } = catalogFor({
    controller,
    latest: { status: 'queued' },
  });
  catalog.claimTask = async () => undefined;
  catalog.listMaintenanceChangesPage = async () => {
    events.push(['change-page']);
    return { values: [], nextChangeId: null };
  };
  catalog.markMaintenanceChangesProcessed = async () => {};
  catalog.completeTaskAndEnqueueTask = async () => {};
  const run = runCatalogMaintenanceWorker(catalog, {
    signal: controller.signal,
    pollIntervalMs: 10,
    scheduleCheckIntervalMs: 1000,
    fullReconcileIntervalMs: 60_000,
  });
  setTimeout(() => controller.abort(), 1100);
  await run;
  assert.equal(events.filter(([kind]) => kind === 'change-page').length, 1);
  assert.equal(events.filter(([kind]) => kind === 'latest').length, 2);
});

test('schedules reconcile retries after a failed durable reconcile task',
  async () => {
    const controller = new AbortController();
    const { catalog, events } = catalogFor({
      task: reconcileTask,
      controller,
    });
    catalog.listMaintenanceChangesPage = async () => ({
      values: [],
      nextChangeId: null,
    });
    catalog.markMaintenanceChangesProcessed = async () => {};
    catalog.completeTaskAndEnqueueTask = async () => {};
    catalog.listNamespaces = async () => {
      throw new Error('namespace listing unavailable');
    };
    const errors = [];
    await runCatalogMaintenanceWorker(catalog, {
      signal: controller.signal,
      scheduleCheckIntervalMs: 1000,
      fullReconcileIntervalMs: 60_000,
      onTaskError: (_task, error) => errors.push(error),
    });
    const retry = events.filter(([kind]) => kind === 'enqueue').at(-1)?.[1];
    assert.equal(retry.dedupeKey, 'maintenance:reconcile');
    assert.deepEqual(errors.map((error) => error.message), [
      'namespace listing unavailable',
    ]);
  });

test('records malformed maintenance payloads as failed tasks', async () => {
  const controller = new AbortController();
  const { catalog, events } = catalogFor({
    task: { ...maintenanceTask, payload: null },
    controller,
  });
  catalog.getTask = async () => ({ status: 'queued' });
  await runCatalogMaintenanceWorker(catalog, { signal: controller.signal });
  const failed = events.find(([kind]) => kind === 'fail');
  assert.equal(failed[1], maintenanceTask.id);
  assert.equal(failed[3].icebergCode, 'INVALID_ARGUMENT');
});

test('rejects unsupported claimed task types and leaves them unqueued',
  async () => {
    const controller = new AbortController();
    const invalidTask = {
      id: 'invalid-task',
      type: 'unsupported',
      payload: {},
    };
    const { catalog, events } = catalogFor({
      task: invalidTask,
      controller,
    });
    await runCatalogMaintenanceWorker(catalog, { signal: controller.signal });
    assert.equal(events.some(([kind]) => kind === 'fail'), true);
    assert.equal(events.some(([kind]) => kind === 'enqueue'), false);
  });
