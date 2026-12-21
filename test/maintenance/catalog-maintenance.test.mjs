import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  catalogMaintenanceTaskType,
  reconcileCatalogMaintenance,
  runCatalogMaintenanceWorker,
} from '../../dist/entrypoints/maintenance.js';
import {
  maintenanceDedupeKey,
  numberSetting,
  reconcileTrackedCatalogMaintenance,
} from '../../dist/maintenance/catalog/scheduler.js';
import {
  runCatalogTaskWorker,
  runDeletedTabularPurgeWorker,
} from '../../dist/maintenance/tasks/worker.js';
import {
  processDataCompaction,
  processDanglingDeleteRemoval,
  processEqualityDeleteConversion,
  processManifestRewrite,
  processOrphanFileRemoval,
  processPositionDeleteRewrite,
  processSnapshotExpiry,
} from '../../dist/maintenance/catalog/operations.js';

const first = { namespace: ['team'], name: 'events' };
const second = { namespace: ['team', 'nested'], name: 'history' };
const snapshotType = 'system.snapshot-expiry';
const policy = (identifier, config = {}, enabled = true) => ({
  type: snapshotType,
  enabled,
  config,
  appliedAt: 'table',
  policyId: `policy-${identifier.name}`,
  updatedAt: 0,
});

test('maintenance reconciliation walks nested listings and deduplicates tasks',
  async () => {
    const enqueued = [];
    const catalog = {
      async listTables(namespace) {
        if (namespace.join('.') === 'team') {
          return [first];
        }
        if (namespace.join('.') === 'team.nested') {
          return [second];
        }
        return [];
      },
      async listNamespaces(parent) {
        if (parent.length === 0) {
          return [['team']];
        }
        if (parent.join('.') === 'team') {
          return [['team', 'nested']];
        }
        return [];
      },
      async getApplicableMaintenancePolicies({ identifier }) {
        return identifier.name === first.name
          ? [policy(identifier)]
          : [policy(identifier, {}, false)];
      },
      async getLatestTaskByDedupeKey() { return undefined; },
      async enqueueTask(task) {
        enqueued.push(task);
        return { task, created: true };
      },
    };
    assert.equal(await reconcileCatalogMaintenance(catalog, undefined, 100), 1);
    assert.equal(enqueued.length, 1);
    assert.deepEqual(enqueued[0], {
      type: catalogMaintenanceTaskType,
      payload: { identifier: first, policyType: snapshotType },
      availableAt: 100,
      dedupeKey: maintenanceDedupeKey(snapshotType, first),
    });
    assert.equal(maintenanceDedupeKey(snapshotType, first),
      maintenanceDedupeKey(snapshotType, first));
    assert.notEqual(maintenanceDedupeKey(snapshotType, first),
      maintenanceDedupeKey(snapshotType, second));
    assert.equal(numberSetting(undefined, 5), 5);
    assert.equal(numberSetting(10, 5), 10);
    assert.throws(() => numberSetting(0, 5), {
      icebergCode: 'INVALID_METADATA',
    });
    await assert.rejects(
      reconcileCatalogMaintenance(catalog, undefined, -1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  },
);

test('tracked maintenance changes cancel stale work and process every page',
  async () => {
    const requests = [];
    const marked = [];
    const cancelled = [];
    const enqueued = [];
    const deletedKey = maintenanceDedupeKey(snapshotType, first);
    const changedKey = maintenanceDedupeKey(snapshotType, second);
    const catalog = {
      async listMaintenanceChangesPage(options) {
        requests.push(options.afterChangeId);
        return options.afterChangeId === 0
          ? {
            values: [{ id: 1, type: 'table-deleted', identifier: first }],
            nextChangeId: 2,
          }
          : {
            values: [{
              id: 2,
              type: 'policy',
              scope: { type: 'table', identifier: second },
            }],
            nextChangeId: null,
          };
      },
      async markMaintenanceChangesProcessed(ids) { marked.push([...ids]); },
      async tableExists(identifier) { return identifier.name === second.name; },
      async cancelTask(id) { cancelled.push(id); },
      async getLatestTaskByDedupeKey(key) {
        if (key === deletedKey) {
          return { id: 'deleted-task', status: 'queued' };
        }
        if (key === changedKey) {
          return { id: 'stale-task', status: 'queued' };
        }
      },
      async getApplicableMaintenancePolicies() { return [policy(second)]; },
      async enqueueTask(task) {
        enqueued.push(task);
        return { task, created: true };
      },
    };
    assert.equal(await reconcileTrackedCatalogMaintenance(catalog), true);
    assert.deepEqual(requests, [0, 1]);
    assert.deepEqual(marked, [[1], [2]]);
    assert.deepEqual(cancelled, ['deleted-task', 'stale-task']);
    assert.equal(enqueued.length, 1);
    assert.equal(enqueued[0].dedupeKey, changedKey);
    assert.equal(await reconcileTrackedCatalogMaintenance({}), false);
  },
);

async function runTask(type, config, {
  enabled = true,
  gc = 'true',
  version = 3,
} = {}) {
  const controller = new AbortController();
  const events = [];
  const policyValue = { ...policy(first, config, enabled), type };
  const table = {
    metadata: {
      location: 'file:///warehouse/team/events',
      properties: { 'gc.enabled': gc },
      'format-version': version,
    },
    async expireSnapshots(options) {
      events.push(['expire', options]);
      return { metadataLocation: 'file:///warehouse/team/metadata-v2.json' };
    },
    async removeOrphanFiles(options) {
      events.push(['orphans', options]);
      return { deleted: 2 };
    },
    async compact(options) {
      events.push(['compact', options]);
      return { metadataLocation: 'file:///warehouse/team/metadata-v3.json' };
    },
    async rewriteManifests(options) {
      events.push(['manifests', options]);
      return { metadataLocation: 'file:///warehouse/team/metadata-v4.json' };
    },
    async rewritePositionDeleteFiles(options) {
      events.push(['position-deletes', options]);
      return { metadataLocation: 'file:///warehouse/team/metadata-v5.json' };
    },
    async convertEqualityDeletes(options) {
      events.push(['convert-equality', options]);
      return { metadataLocation: 'file:///warehouse/team/metadata-v6.json' };
    },
    async removeDanglingDeletes(options) {
      events.push(['remove-dangling', options]);
      return { metadataLocation: 'file:///warehouse/team/metadata-v7.json' };
    },
  };
  let claimed = false;
  const catalog = {
    async listNamespaces() { return []; },
    async listTables() { return []; },
    async getApplicableMaintenancePolicies() { return [policyValue]; },
    async getLatestTaskByDedupeKey() { return undefined; },
    async enqueueTask(task) {
      events.push(['enqueue', task]);
      return { task, created: true };
    },
    async claimTask() {
    if (claimed) {
      return undefined;
    }
      claimed = true;
      return {
        id: 'task-1',
        type: catalogMaintenanceTaskType,
        payload: { identifier: first, policyType: type },
      };
    },
    async loadTable() { return table; },
    async completeTask(id, worker, result) {
      events.push(['complete', id, worker, result]);
      controller.abort();
      return true;
    },
    async failTask(id, worker, error) {
      events.push(['fail', id, worker, error]);
      controller.abort();
    },
    async getTask() { return { status: 'failed' }; },
  };
  const failures = [];
  await runCatalogMaintenanceWorker(catalog, {
    workerId: 'maintenance-test',
    leaseMs: 1000,
    pollIntervalMs: 10,
    idleTimeoutMs: 1000,
    scheduleCheckIntervalMs: 1000,
    fullReconcileIntervalMs: 60_000,
    signal: controller.signal,
    onTaskError: async (task, error) => failures.push([task, error]),
  });
  return { events, failures };
}

function operationTable({
  version = 3,
  gc = 'true',
  currentSnapshotId,
  snapshots,
} = {}) {
  const calls = [];
  const table = {
    metadata: {
      location: 'file:///warehouse/team/events',
      properties: { 'gc.enabled': gc },
      'format-version': version,
      ...(currentSnapshotId !== undefined && {
        'current-snapshot-id': currentSnapshotId,
      }),
      ...(snapshots !== undefined && { snapshots }),
    },
    async expireSnapshots(options) {
      calls.push(['expire', options]);
      return { metadataLocation: 'next' };
    },
    async removeOrphanFiles(options) {
      calls.push(['orphans', options]);
      return { deleted: 1 };
    },
    async compact(options) {
      calls.push(['compact', options]);
      return { metadataLocation: 'next' };
    },
    async rewriteManifests(options) {
      calls.push(['manifests', options]);
      return { metadataLocation: 'next' };
    },
    async rewritePositionDeleteFiles(options) {
      calls.push(['position-deletes', options]);
      return { metadataLocation: 'next' };
    },
    async convertEqualityDeletes(options) {
      calls.push(['convert-equality', options]);
      return { metadataLocation: 'next' };
    },
    async removeDanglingDeletes(options) {
      calls.push(['remove-dangling', options]);
      return { metadataLocation: 'next' };
    },
  };
  return { table, calls };
}

test('maintenance operation policies validate settings and format gates',
  async () => {
    const signal = new AbortController().signal;
    const { table, calls } = operationTable();
    assert.deepEqual(await processSnapshotExpiry(table, {
      'max-snapshot-age-ms': 250,
      'min-snapshots-to-keep': 2,
      'clean-expired-metadata': true,
      'cleanup-level': 'all',
    }, signal, 1000), { metadataLocation: 'next' });
    assert.deepEqual(calls[0][1], {
      olderThan: 750,
      retainLast: 2,
      cleanExpiredMetadata: true,
      cleanupLevel: 'all',
      signal,
    });
    assert.deepEqual(await processSnapshotExpiry(
      operationTable({ gc: 'false' }).table,
      { 'cleanup-level': 'metadata-only' }, signal, 1000,
    ), { skipped: 'gc-disabled' });
    assert.throws(
      () => processSnapshotExpiry(table, { 'cleanup-level': 'bad' }, signal,
        1000),
      { icebergCode: 'INVALID_METADATA' },
    );
    assert.throws(
      () => processSnapshotExpiry(table, { 'max-snapshot-age-ms': 0 }, signal,
        1000),
      { icebergCode: 'INVALID_METADATA' },
    );

    const orphan = await processOrphanFileRemoval(table, {
      'older-than-ms': 250,
    }, signal, 1000);
    assert.deepEqual(orphan, { deleted: 1 });
    assert.deepEqual(calls.at(-1), ['orphans', {
      olderThan: 750,
      dryRun: true,
      trustedLocation: table.metadata.location,
      signal,
    }]);
    assert.deepEqual(await processOrphanFileRemoval(
      operationTable({ gc: 'false' }).table,
      { 'dry-run': false }, signal, 1000,
    ), { skipped: 'gc-disabled' });

    await processDataCompaction(table, {
      'target-file-size-bytes': 1024,
      'min-input-files': 2,
      'max-files-to-rewrite': 4,
    }, signal);
    assert.deepEqual(calls.at(-1)[1], {
      targetFileSizeBytes: 1024,
      selection: { minInputFiles: 2, maxFilesToRewrite: 4 },
      signal,
    });
    await assert.rejects(
      processDataCompaction(table, { 'min-input-files': 0 }, signal),
      { icebergCode: 'INVALID_METADATA' },
    );

    await processManifestRewrite(table, {
      content: 'all', 'refresh-statistics': false, 'skip-if-optimal': true,
    }, signal);
    assert.deepEqual(calls.at(-1)[1], {
      content: 'all', refreshStatistics: false, skipIfOptimal: true, signal,
    });
    await assert.rejects(
      processManifestRewrite(table, { content: 'unknown' }, signal),
      { icebergCode: 'INVALID_METADATA' },
    );
    await assert.rejects(
      processManifestRewrite(table, { 'refresh-statistics': 'yes' }, signal),
      { icebergCode: 'INVALID_METADATA' },
    );
    await assert.rejects(
      processManifestRewrite(table, { 'skip-if-optimal': 'yes' }, signal),
      { icebergCode: 'INVALID_METADATA' },
    );
    assert.deepEqual(await processManifestRewrite(table, {
      'refresh-statistics': true,
    }, signal), {
      skipped: 'statistics-refresh-requires-native-v4-data-manifests',
    });
    const missingRoot = operationTable({
      version: 4,
      currentSnapshotId: 7,
      snapshots: [{ 'snapshot-id': 7 }],
    });
    assert.deepEqual(await processManifestRewrite(missingRoot.table, {
      'refresh-statistics': true,
    }, signal), {
      skipped: 'statistics-refresh-requires-native-v4-data-manifests',
    });
    const nativeRoot = operationTable({
      version: 4,
      currentSnapshotId: 7,
      snapshots: [{ 'snapshot-id': 7, 'root-manifest': 'metadata/root' }],
    });
    assert.deepEqual(await processManifestRewrite(nativeRoot.table, {
      content: 'data', 'refresh-statistics': true,
    }, signal), { metadataLocation: 'next' });

    assert.deepEqual(await processPositionDeleteRewrite(
      operationTable({ version: 1 }).table, {}, signal,
    ), { skipped: 'position-delete-rewrite-requires-v2' });
    await assert.rejects(
      processPositionDeleteRewrite(table, { 'rewrite-all': 'yes' }, signal),
      { icebergCode: 'INVALID_METADATA' },
    );
    await assert.rejects(
      processPositionDeleteRewrite(table, { 'rewrite-job-order': 'random' },
        signal),
      { icebergCode: 'INVALID_METADATA' },
    );
    await processPositionDeleteRewrite(table, {
      'rewrite-all': true, 'rewrite-job-order': 'bytes-asc',
    }, signal);
    assert.deepEqual(calls.at(-1)[1].selection, {
      rewriteAll: true, rewriteJobOrder: 'bytes-asc',
    });

    assert.deepEqual(await processEqualityDeleteConversion(
      operationTable({ version: 2 }).table, signal,
    ), { skipped: 'equality-delete-conversion-requires-v3' });
    await processEqualityDeleteConversion(table, signal);
    assert.deepEqual(calls.at(-1), ['convert-equality', { signal }]);
    await processDanglingDeleteRemoval(table, signal);
    assert.deepEqual(calls.at(-1), ['remove-dangling', { signal }]);
  },
);

test(
  'maintenance worker executes snapshot expiry and compaction tasks',
  async () => {
  const expiry = await runTask(snapshotType, {
    'max-snapshot-age-ms': 1000,
    'min-snapshots-to-keep': 2,
    'clean-expired-metadata': true,
  });
  const expiryCall = expiry.events.find(([kind]) => kind === 'expire');
  assert.ok(expiryCall, JSON.stringify(expiry.events));
  assert.equal(expiryCall[1].retainLast, 2);
  assert.equal(expiryCall[1].cleanExpiredMetadata, true);
  assert.equal(expiry.failures.length, 0);
  assert.ok(expiry.events.some(([kind]) => kind === 'complete'));
  assert.ok(expiry.events.some(([kind]) => kind === 'enqueue'));

  const compaction = await runTask('system.data-compaction', {
    'target-file-size-bytes': 4096,
    'min-input-files': 2,
    'max-files-to-rewrite': 4,
  });
  const compactCall = compaction.events.find(([kind]) => kind === 'compact');
  assert.deepEqual(compactCall[1].selection, {
    minInputFiles: 2,
    maxFilesToRewrite: 4,
  });
  assert.equal(compaction.failures.length, 0);
  },
);

test('maintenance worker skips disabled cleanup and reports invalid policies',
  async () => {
    const disabled = await runTask('system.orphan-file-removal', {
      'dry-run': false,
    }, { gc: 'false' });
    assert.ok(disabled.events.some(([kind, , , result]) =>
      kind === 'complete' && result?.skipped === 'gc-disabled'
    ), JSON.stringify(disabled.events));
    assert.equal(disabled.events.some(([kind]) => kind === 'orphans'), false);

    const skipped = await runTask(snapshotType, {}, { enabled: false });
    assert.ok(skipped.events.some(([kind, , , result]) =>
      kind === 'complete' && result?.skipped === 'policy-disabled'
    ));
    assert.equal(skipped.events.some(([kind]) => kind === 'enqueue'), false);

    const invalid = await runTask(snapshotType, { 'cleanup-level': 'bad' });
    assert.equal(invalid.events.filter(([kind]) => kind === 'fail').length, 1);
    assert.equal(invalid.failures[0][1]?.icebergCode, 'INVALID_METADATA');
    assert.ok(invalid.events.some(([kind]) => kind === 'enqueue'));
  },
);

test('maintenance worker runs manifest and delete maintenance policies', async () => {
  const manifests = await runTask('system.manifest-rewrite', {
    'target-size-bytes': 4096,
    content: 'deletes',
    'refresh-statistics': false,
    'skip-if-optimal': true,
  }, { version: 4 });
  const manifestCall = manifests.events.find(([kind]) => kind === 'manifests');
  assert.deepEqual(manifestCall[1], {
    targetSizeBytes: 4096,
    content: 'deletes',
    refreshStatistics: false,
    skipIfOptimal: true,
    signal: manifestCall[1].signal,
  });
  assert.equal(manifests.failures.length, 0);

  const refreshSkipped = await runTask('system.manifest-rewrite', {
    'refresh-statistics': true,
  }, { version: 3 });
  assert.ok(refreshSkipped.events.some(([kind, , , result]) =>
    kind === 'complete' &&
    result?.skipped === 'statistics-refresh-requires-native-v4-data-manifests'
  ));
  const invalidContent = await runTask('system.manifest-rewrite', {
    content: 'unknown',
  });
  assert.equal(invalidContent.failures[0][1].icebergCode, 'INVALID_METADATA');
  const invalidRefresh = await runTask('system.manifest-rewrite', {
    'refresh-statistics': 'yes',
  });
  assert.equal(invalidRefresh.failures[0][1].icebergCode, 'INVALID_METADATA');
  const invalidSkip = await runTask('system.manifest-rewrite', {
    'skip-if-optimal': 'yes',
  });
  assert.equal(invalidSkip.failures[0][1].icebergCode, 'INVALID_METADATA');

  const deletes = await runTask('system.position-delete-rewrite', {
    'min-input-files': 2,
    'max-files-to-rewrite': 4,
    'rewrite-all': true,
    'rewrite-job-order': 'files-desc',
  }, { version: 3 });
  const deleteCall = deletes.events.find(
    ([kind]) => kind === 'position-deletes',
  );
  assert.deepEqual(deleteCall[1].selection, {
    minInputFiles: 2,
    maxFilesToRewrite: 4,
    rewriteAll: true,
    rewriteJobOrder: 'files-desc',
  });
  const olderDeletes = await runTask('system.position-delete-rewrite', {}, {
    version: 1,
  });
  assert.ok(olderDeletes.events.some(([kind, , , result]) =>
    kind === 'complete' &&
    result?.skipped === 'position-delete-rewrite-requires-v2'
  ));
  const invalidRewriteAll = await runTask('system.position-delete-rewrite', {
    'rewrite-all': 'yes',
  });
  assert.equal(
    invalidRewriteAll.failures[0][1].icebergCode, 'INVALID_METADATA',
  );
  const invalidOrder = await runTask('system.position-delete-rewrite', {
    'rewrite-job-order': 'random',
  });
  assert.equal(invalidOrder.failures[0][1].icebergCode, 'INVALID_METADATA');

  const oldEquality = await runTask('system.equality-delete-conversion', {}, {
    version: 2,
  });
  assert.ok(oldEquality.events.some(([kind, , , result]) =>
    kind === 'complete' &&
    result?.skipped === 'equality-delete-conversion-requires-v3'
  ));
  const equality = await runTask('system.equality-delete-conversion', {}, {
    version: 3,
  });
  assert.ok(equality.events.some(([kind]) => kind === 'convert-equality'));
  const dangling = await runTask('system.dangling-delete-removal', {});
  assert.ok(dangling.events.some(([kind]) => kind === 'remove-dangling'));
});

function taskQueue(task, controller, options = {}) {
  const events = [];
  let claimed = false;
  const queue = {
    async claimTask(...args) {
      events.push(['claim', ...args]);
      if (claimed) {
        return undefined;
      }
      claimed = true;
      return task;
    },
    async heartbeatTask(...args) {
      events.push(['heartbeat', ...args]);
      if (options.heartbeatError) {
        throw options.heartbeatError;
      }
      return options.heartbeat ?? true;
    },
    async completeTask(...args) {
      events.push(['complete', ...args]);
      controller.abort();
      return options.completed ?? true;
    },
    async failTask(...args) {
      events.push(['fail', ...args]);
      controller.abort();
      if (options.failError) {
        throw options.failError;
      }
    },
    async enqueueTask(taskValue) {
      events.push(['enqueue', taskValue]);
    },
  };
  if (options.atomic) {
    queue.completeTaskAndEnqueueTask = async (...args) => {
      events.push(['completeAndEnqueue', ...args]);
      controller.abort();
    };
  }
  return { queue, events };
}

test('task worker handles completion callbacks, failures and lease heartbeats',
  async () => {
    const next = { type: 'follow-up', payload: { value: 2 } };
    const controller = new AbortController();
    const atomic = taskQueue({ id: 'one', type: 'first' }, controller, {
      atomic: true,
    });
    await runCatalogTaskWorker(atomic.queue, async () => 'done', {
      workerId: 'worker',
      leaseMs: 1000,
      pollIntervalMs: 10,
      signal: controller.signal,
      onTaskSuccess: () => next,
    });
    assert.deepEqual(
      atomic.events.filter(([type]) => type === 'completeAndEnqueue'),
      [['completeAndEnqueue', 'one', 'worker', 'done', next]],
    );

    const fallbackController = new AbortController();
    const fallback = taskQueue(
      { id: 'two', type: 'first' },
      fallbackController,
      { completed: false },
    );
    await runCatalogTaskWorker(fallback.queue, async () => 'done', {
      workerId: 'worker',
      leaseMs: 1000,
      pollIntervalMs: 10,
      signal: fallbackController.signal,
      onTaskSuccess: () => next,
    });
    assert.equal(fallback.events.some(([type]) => type === 'enqueue'), false);

    const failedController = new AbortController();
    const failure = new Error('processor failed');
    const failed = taskQueue({ id: 'three', type: 'first' }, failedController, {
      failError: new Error('queue unavailable'),
    });
    const reported = [];
    await runCatalogTaskWorker(failed.queue, async () => {
      throw failure;
    }, {
      workerId: 'worker',
      leaseMs: 1000,
      pollIntervalMs: 10,
      signal: failedController.signal,
      onTaskError: (task, error) => reported.push([task.id, error]),
    });
    assert.deepEqual(reported, [['three', failure]]);
    assert.ok(failed.events.some(([type]) => type === 'fail'));

    const heartbeatController = new AbortController();
    const heartbeat = taskQueue(
      { id: 'four', type: 'first' },
      heartbeatController,
    );
    await runCatalogTaskWorker(heartbeat.queue, async () =>
      new Promise((resolve) => setTimeout(() => resolve('renewed'), 1100)), {
      workerId: 'worker',
      leaseMs: 3000,
      pollIntervalMs: 10,
      signal: heartbeatController.signal,
    });
    assert.ok(heartbeat.events.some(([type]) => type === 'heartbeat'));
  });

test('task worker stops on abort and idle timeout and validates settings',
  async () => {
    const controller = new AbortController();
    const waiting = taskQueue(undefined, controller);
    const run = runCatalogTaskWorker(waiting.queue, async () => {}, {
      workerId: 'worker',
      pollIntervalMs: 10,
      signal: controller.signal,
    });
    setTimeout(() => controller.abort(), 25);
    await run;
    assert.ok(waiting.events.filter(([type]) => type === 'claim').length >= 1);

    const originalNow = Date.now;
    let now = 0;
    Date.now = () => (now += 1100);
    try {
      const idleController = new AbortController();
      const idle = taskQueue(undefined, idleController);
      await runCatalogTaskWorker(idle.queue, async () => {}, {
        workerId: 'worker',
        pollIntervalMs: 10,
        idleTimeoutMs: 1000,
      });
      assert.equal(idle.events.filter(([type]) => type === 'claim').length, 1);
    } finally {
      Date.now = originalNow;
    }

    for (const options of [
      { workerId: '  ' },
      { leaseMs: 999 },
      { leaseMs: 86_400_001 },
      { pollIntervalMs: 9 },
      { pollIntervalMs: 60_001 },
      { idleTimeoutMs: 999 },
    ]) {
      await assert.rejects(
        runCatalogTaskWorker({}, async () => {}, options),
        { icebergCode: 'INVALID_ARGUMENT' },
      );
    }
    await assert.rejects(
      runCatalogTaskWorker({}, undefined, {}),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  });

test('deleted tabular purge worker validates task payloads and outcomes',
  async () => {
    const controller = new AbortController();
    const calls = [];
    const { queue, events } = taskQueue({
      id: 'purge-one',
      type: 'deleted-tabular.purge-expired',
      payload: { limit: 25 },
    }, controller);
    queue.purgeExpiredDeletedTabulars = async (limit) => {
      calls.push(limit);
      return { deleted: 3, failed: 0 };
    };
    await runDeletedTabularPurgeWorker(queue, {
      workerId: 'purger',
      leaseMs: 1000,
      pollIntervalMs: 10,
      signal: controller.signal,
    });
    assert.deepEqual(calls, [25]);
    assert.equal(events[0][0], 'claim');
    assert.equal(events[0][1], 'purger');
    assert.equal(events[0][2], 1000);
    assert.equal(typeof events[0][3], 'number');
    assert.deepEqual(events[0][4], ['deleted-tabular.purge-expired']);

    for (const [task, expected] of [
      [
        { type: 'other', payload: {} },
        'UNSUPPORTED_FEATURE',
      ],
      [
        { type: 'deleted-tabular.purge-expired', payload: { limit: 0 } },
        'INVALID_ARGUMENT',
      ],
      [
        { type: 'deleted-tabular.purge-expired' },
        'INTERNAL_ERROR',
      ],
    ]) {
      const failedController = new AbortController();
      const failed = taskQueue({ id: 'bad', ...task }, failedController);
      const purgeCalls = [];
      failed.queue.purgeExpiredDeletedTabulars = async () => {
        purgeCalls.push(true);
        return { deleted: 0, failed: 1 };
      };
      const errors = [];
      await runDeletedTabularPurgeWorker(failed.queue, {
        workerId: 'purger',
        leaseMs: 1000,
        pollIntervalMs: 10,
        signal: failedController.signal,
        onTaskError: (_task, error) => errors.push(error),
      });
      assert.equal(errors.length, 1);
      assert.equal(errors[0].icebergCode, expected);
      assert.deepEqual(purgeCalls, expected === 'INTERNAL_ERROR' ? [true] : []);
    }
  });
