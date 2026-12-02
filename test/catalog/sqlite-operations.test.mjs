import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';
import { runWithCatalogChangeEventContext } from
  '../../dist/catalog/sql/catalog-change-event-context.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const warehouseScope = { type: 'warehouse' };
const namespaceScope = { type: 'namespace', namespace: ['events'] };
const tableIdentifier = { namespace: ['events'], name: 'records' };
const tableScope = { type: 'table', identifier: tableIdentifier };
const invalidArgument = (error) => error?.icebergCode === 'INVALID_ARGUMENT';

async function openCatalog(t, name = 'operations') {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-catalog-operations-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    name,
    warehouse: join(root, 'warehouse'),
  });
  t.after(() => catalog.close());
  return catalog;
}

test('SQLite tasks dedupe, claim, heartbeat and complete', async (t) => {
  const catalog = await openCatalog(t);
  const input = {
    type: 'metadata.cleanup',
    payload: { table: 'events.records' },
    availableAt: 1000,
    maxAttempts: 2,
    dedupeKey: 'cleanup:events.records',
  };
  const created = await catalog.enqueueTask(input);
  const duplicate = await catalog.enqueueTask(input);
  assert.equal(created.created, true);
  assert.equal(duplicate.created, false);
  assert.equal(duplicate.task.id, created.task.id);
  assert.equal(created.task.status, 'queued');
  assert.deepEqual(created.task.payload, input.payload);
  assert.equal(await catalog.claimTask('worker-a', 1000, 999), undefined);
  assert.equal(await catalog.claimTask('worker-a', 1000, 1000, []), undefined);
  assert.equal(
    await catalog.claimTask('worker-a', 1000, 1000, ['orphan.cleanup']),
    undefined,
  );

  const claimed = await catalog.claimTask(
    'worker-a', 1000, 1000, ['metadata.cleanup'],
  );
  assert.equal(claimed.status, 'running');
  assert.equal(claimed.attempts, 1);
  assert.equal(claimed.workerId, 'worker-a');
  assert.equal(claimed.leaseExpiresAt, 2000);
  assert.equal(
    await catalog.heartbeatTask(claimed.id, 'worker-b', 2000, 1010),
    false,
  );
  assert.equal(
    await catalog.heartbeatTask(claimed.id, 'worker-a', 2000, 1010),
    true,
  );
  assert.equal(
    await catalog.completeTask(claimed.id, 'worker-b', {}, 1020),
    false,
  );
  assert.throws(
    () => catalog.completeTask(
      claimed.id, 'worker-a', { unsupported: 1n }, 1020,
    ),
    invalidArgument,
  );
  assert.equal(
    await catalog.completeTask(
      claimed.id,
      'worker-a',
      { deletedFiles: 3 },
      1020,
    ),
    true,
  );
  const completed = catalog.getTask(claimed.id);
  assert.equal(completed.status, 'succeeded');
  assert.deepEqual(completed.result, { deletedFiles: 3 });
  assert.equal(completed.workerId, undefined);
  assert.equal(completed.leaseExpiresAt, undefined);
  assert.equal(
    catalog.getLatestTaskByDedupeKey(input.dedupeKey).id,
    claimed.id,
  );
  const newAttempt = await catalog.enqueueTask(input);
  assert.equal(newAttempt.created, true);
  assert.notEqual(newAttempt.task.id, claimed.id);

  const stats = catalog.getTaskQueueStats(1100);
  assert.equal(stats.catalogName, 'operations');
  assert.equal(stats.sampledAt, 1100);
  assert.equal(stats.queued, 1);
  assert.equal(stats.succeeded, 1);
  assert.equal(stats.byType[0].ready, 1);
  assert.equal(stats.byType[0].succeeded, 1);

  assert.throws(() => catalog.getLatestTaskByDedupeKey(' '), invalidArgument);
  assert.throws(() => catalog.getTask('invalid'), invalidArgument);
  assert.throws(() => catalog.getTaskQueueStats(-1), invalidArgument);
  assert.throws(() => catalog.enqueueTask({ type: 'Bad' }), invalidArgument);
  assert.throws(
    () => catalog.enqueueTask({ type: 'metadata.cleanup', payload: 1n }),
    invalidArgument,
  );
  assert.throws(
    () => catalog.enqueueTask({ type: 'metadata.cleanup', dedupeKey: ' ' }),
    invalidArgument,
  );
});

test('SQLite tasks retry, reclaim leases, filter and cancel', async (t) => {
  const catalog = await openCatalog(t);
  const retry = await catalog.enqueueTask({
    type: 'snapshot.expire',
    availableAt: 40_000,
    maxAttempts: 2,
  });
  const first = await catalog.claimTask(
    'worker-a', 1000, 40_000, ['snapshot.expire'],
  );
  assert.equal(first.id, retry.task.id);
  assert.equal(
    await catalog.failTask(
      first.id, 'worker-a', new Error('temporary'), 40_001,
    ),
    true,
  );
  let queued = catalog.getTask(first.id);
  assert.equal(queued.status, 'queued');
  assert.equal(queued.error, 'temporary');
  assert.equal(queued.availableAt, 70_001);
  assert.equal(await catalog.claimTask('worker-b', 1000, 70_000), undefined);
  const second = await catalog.claimTask('worker-b', 1000, 70_001);
  assert.equal(second.attempts, 2);
  assert.equal(
    await catalog.failTask(second.id, 'worker-b', 'permanent', 70_002),
    true,
  );
  queued = catalog.getTask(second.id);
  assert.equal(queued.status, 'failed');
  assert.equal(queued.error, 'permanent');
  assert.equal(
    await catalog.failTask(second.id, 'worker-b', 'again', 70_003),
    false,
  );

  const lease = await catalog.enqueueTask({
    type: 'orphan.cleanup',
    availableAt: 80_000,
    maxAttempts: 2,
  });
  const leaseOne = await catalog.claimTask('worker-a', 1000, 80_000);
  assert.equal(leaseOne.id, lease.task.id);
  const leaseTwo = await catalog.claimTask('worker-b', 1000, 81_000);
  assert.equal(leaseTwo.id, lease.task.id);
  assert.equal(leaseTwo.attempts, 2);
  assert.equal(await catalog.claimTask('worker-c', 1000, 82_000), undefined);
  const expired = catalog.getTask(lease.task.id);
  assert.equal(expired.status, 'failed');
  assert.match(expired.error, /lease expired/i);

  const cancelled = await catalog.enqueueTask({
    type: 'view.refresh',
    availableAt: 90_000,
  });
  assert.equal(await catalog.cancelTask(cancelled.task.id, 90_001), true);
  assert.equal(catalog.getTask(cancelled.task.id).status, 'cancelled');
  assert.equal(await catalog.cancelTask(cancelled.task.id, 90_002), false);
  assert.equal(await catalog.claimTask('worker-d', 1000, 90_001), undefined);

  assert.throws(
    () => catalog.claimTask(' ', 1000, 100_000),
    invalidArgument,
  );
  assert.throws(
    () => catalog.claimTask('worker', 999, 100_000),
    invalidArgument,
  );
  assert.throws(
    () => catalog.claimTask('worker', 1000, 100_000, ['Bad type']),
    invalidArgument,
  );
  assert.throws(
    () => catalog.cancelTask(cancelled.task.id, -1),
    invalidArgument,
  );
  assert.throws(
    () => catalog.listTasksPage({ pageToken: '', pageSize: 0 }),
    invalidArgument,
  );
  assert.throws(
    () => catalog.listTasksPage({
      pageToken: '', pageSize: 10, status: 'unknown',
    }),
    invalidArgument,
  );
});

test('SQLite tasks complete with a deduplicated follow-up', async (t) => {
  const catalog = await openCatalog(t);
  const parent = await catalog.enqueueTask({
    type: 'maintenance.scan',
    availableAt: 100_000,
  });
  const running = await catalog.claimTask('maintenance-worker', 1000, 100_000);
  const followUp = {
    type: 'maintenance.compact',
    payload: { namespace: ['events'] },
    dedupeKey: 'maintenance:events',
    availableAt: 100_020,
  };
  assert.equal(running.id, parent.task.id);
  assert.equal(
    await catalog.completeTaskAndEnqueueTask(
      running.id,
      'maintenance-worker',
      { scanned: 4 },
      followUp,
      100_010,
    ),
    true,
  );
  assert.equal(catalog.getTask(parent.task.id).status, 'succeeded');
  assert.equal(
    catalog.getLatestTaskByDedupeKey(followUp.dedupeKey).type,
    'maintenance.compact',
  );

  const secondParent = await catalog.enqueueTask({
    type: 'maintenance.scan',
    availableAt: 100_019,
  });
  const existing = await catalog.enqueueTask(followUp);
  const secondRunning = await catalog.claimTask(
    'maintenance-worker', 1000, 100_019,
  );
  assert.equal(secondRunning.id, secondParent.task.id);
  const before = catalog.listTasksPage({
    pageToken: '', pageSize: 20,
  }).values.length;
  assert.equal(
    await catalog.completeTaskAndEnqueueTask(
      secondRunning.id,
      'maintenance-worker',
      null,
      followUp,
      100_030,
    ),
    true,
  );
  assert.equal(catalog.getTask(existing.task.id).status, 'queued');
  assert.equal(
    catalog.listTasksPage({ pageToken: '', pageSize: 20 }).values.length,
    before,
  );
  const childRunning = await catalog.claimTask(
    'maintenance-worker', 1000, 100_020,
  );
  assert.equal(childRunning.id, existing.task.id);
  assert.equal(
    await catalog.completeTask(childRunning.id, 'maintenance-worker'),
    true,
  );
  assert.equal(
    await catalog.completeTaskAndEnqueueTask(
      randomUUID(), 'maintenance-worker', null, followUp, 100_040,
    ),
    false,
  );

  const thirdParent = await catalog.enqueueTask({
    type: 'maintenance.scan',
    availableAt: 100_050,
  });
  const thirdRunning = await catalog.claimTask(
    'maintenance-worker', 1000, 100_050,
  );
  assert.equal(thirdRunning.id, thirdParent.task.id);
  assert.throws(
    () => catalog.completeTaskAndEnqueueTask(
      thirdRunning.id,
      'maintenance-worker',
      null,
      { type: 'Invalid type' },
      100_060,
    ),
    invalidArgument,
  );
  assert.equal(catalog.getTask(thirdParent.task.id).status, 'running');
});

test('SQLite policies merge by scope and enqueue changes', async (t) => {
  const catalog = await openCatalog(t);
  const warehousePolicy = await catalog.putMaintenancePolicy(
    'system.snapshot-expiry',
    warehouseScope,
    {
      version: '1',
      enabled: true,
      config: {
        'max-snapshot-age-ms': 24 * 60 * 60 * 1000,
        'min-snapshots-to-keep': 1,
      },
    },
  );
  const namespacePolicy = await catalog.putMaintenancePolicy(
    'system.snapshot-expiry',
    namespaceScope,
    {
      version: '1',
      enabled: true,
      config: { 'max-snapshot-age-ms': 48 * 60 * 60 * 1000 },
    },
  );
  const tablePolicy = await catalog.putMaintenancePolicy(
    'system.snapshot-expiry',
    tableScope,
    {
      version: '1',
      enabled: false,
      config: { 'cleanup-level': 'all' },
    },
  );
  await catalog.putMaintenancePolicy(
    'system.orphan-file-removal',
    warehouseScope,
    {
      version: '1',
      enabled: true,
      config: { 'older-than-ms': 24 * 60 * 60 * 1000, 'dry-run': true },
    },
  );
  await catalog.putMaintenancePolicy(
    'system.data-compaction',
    warehouseScope,
    {
      version: '1',
      enabled: true,
      config: { 'target-file-size-bytes': 128 * 1024 * 1024 },
    },
  );

  assert.deepEqual(
    await catalog.getMaintenancePolicy('system.snapshot-expiry', tableScope),
    tablePolicy,
  );
  const applicable = await catalog.getApplicableMaintenancePolicies(tableScope);
  const expiry = applicable.find((policy) =>
    policy.type === 'system.snapshot-expiry'
  );
  assert.equal(expiry.enabled, false);
  assert.equal(expiry.appliedAt, 'table');
  assert.equal(expiry.policyId, tablePolicy.id);
  assert.equal(expiry.config['max-snapshot-age-ms'], 48 * 60 * 60 * 1000);
  assert.equal(expiry.config['min-snapshots-to-keep'], 1);
  assert.equal(expiry.config['cleanup-level'], 'all');
  assert.ok(
    expiry.updatedAt >= Math.max(
      warehousePolicy.updatedAt,
      namespacePolicy.updatedAt,
    ),
  );

  const replacement = await catalog.putMaintenancePolicy(
    'system.snapshot-expiry',
    tableScope,
    {
      version: '1',
      enabled: true,
      config: { 'cleanup-level': 'metadata-only' },
    },
  );
  assert.equal(replacement.id, tablePolicy.id);
  assert.equal(replacement.content.config['cleanup-level'], 'metadata-only');

  const allPolicies = [];
  let pageToken = '';
  do {
    const page = catalog.listMaintenancePoliciesPage({
      pageToken,
      pageSize: 2,
    });
    allPolicies.push(...page.values);
    pageToken = page.nextPageToken ?? '';
  } while (pageToken);
  assert.equal(allPolicies.length, 5);
  assert.equal(new Set(allPolicies.map((policy) => policy.id)).size, 5);
  assert.equal(
    await catalog.deleteMaintenancePolicy(
      'system.snapshot-expiry', namespaceScope,
    ),
    true,
  );
  assert.equal(
    await catalog.deleteMaintenancePolicy(
      'system.snapshot-expiry', namespaceScope,
    ),
    false,
  );
  assert.equal(
    await catalog.getMaintenancePolicy(
      'system.snapshot-expiry', namespaceScope,
    ),
    undefined,
  );

  await catalog.createNamespace(['events']);
  await runWithCatalogChangeEventContext({
    principal: { id: 'user:catalog-admin' },
    request: { id: 'request-17', method: 'POST', path: '/v1/tables' },
  }, () => catalog.createTable(tableIdentifier, schema));
  catalog.renameTable(tableIdentifier, {
    namespace: ['events'],
    name: 'renamed',
  });

  const changes = [];
  let afterChangeId = 0;
  let nextChangeId = null;
  do {
    const page = catalog.listMaintenanceChangesPage({
      afterChangeId,
      pageSize: 2,
    });
    changes.push(...page.values);
    nextChangeId = page.nextChangeId;
    if (nextChangeId !== null) {
      afterChangeId = nextChangeId;
    }
  } while (nextChangeId !== null);
  assert.ok(changes.some((change) => change.type === 'policy'));
  assert.ok(changes.some((change) => change.type === 'table'));
  const changeIds = changes.map((change) => change.id);
  catalog.markMaintenanceChangesProcessed(changeIds);
  catalog.markMaintenanceChangesProcessed([]);
  assert.deepEqual(
    catalog.listMaintenanceChangesPage({ afterChangeId: 0, pageSize: 10 }),
    { values: [], nextChangeId: null },
  );
  assert.throws(() => catalog.markMaintenanceChangesProcessed([-1]), (error) =>
    error?.icebergCode === 'INVALID_METADATA'
  );
  assert.throws(
    () => catalog.listMaintenanceChangesPage({ afterChangeId: 0, pageSize: 0 }),
    invalidArgument,
  );

  const events = [];
  let eventToken = '';
  do {
    const page = catalog.listCatalogChangeEventsPage({
      pageToken: eventToken,
      pageSize: 1,
    });
    events.push(...page.values);
    eventToken = page.nextPageToken ?? '';
  } while (eventToken);
  assert.deepEqual(events.map((event) => event.type), [
    'table.created',
    'table.renamed',
  ]);
  assert.deepEqual(events[0].principal, { id: 'user:catalog-admin' });
  assert.deepEqual(events[0].request, {
    id: 'request-17', method: 'POST', path: '/v1/tables',
  });
  assert.deepEqual(events[1].previousIdentifier, tableIdentifier);
  assert.ok(events[0].metadataLocation);

  const abort = new AbortController();
  abort.abort();
  assert.throws(
    () => catalog.listCatalogChangeEventsPage({
      pageToken: '',
      pageSize: 10,
      signal: abort.signal,
    }),
    (error) => error?.name === 'AbortError',
  );
  assert.throws(
    () => catalog.listCatalogChangeEventsPage({
      pageToken: 'invalid',
      pageSize: 10,
    }),
    invalidArgument,
  );
  assert.throws(
    () => catalog.putMaintenancePolicy(
      'system.snapshot-expiry',
      warehouseScope,
      { version: '1', enabled: true, config: { 'interval-ms': 1000 } },
    ),
    invalidArgument,
  );
  assert.throws(
    () => catalog.putMaintenancePolicy(
      'invalid',
      warehouseScope,
      { version: '1', enabled: true, config: {} },
    ),
    invalidArgument,
  );
  assert.throws(
    () => catalog.listMaintenancePoliciesPage({ pageToken: '', pageSize: 0 }),
    invalidArgument,
  );
  assert.throws(
    () => catalog.getApplicableMaintenancePolicies({
      type: 'table',
      identifier: { namespace: [], name: '' },
    }),
    invalidArgument,
  );
});
