import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PostgreSQLCatalogTaskQueue } from
  '../../../dist/catalog/sql/postgres/tasks/queue.js';

function database() {
  const tasks = new Map();
  const policies = new Map();
  const calls = [];
  const result = (items = [], rowCount = items.length) => ({
    rows: items,
    rowCount,
  });
  const encodeTask = (input, status = 'queued') => ({
    task_id: input.id,
    catalog_name: input.catalogName,
    task_type: input.type,
    task_status: status,
    payload_json: input.payload,
    result_json: input.resultJson ?? null,
    error_message: input.errorMessage ?? null,
    attempts: input.attempts,
    max_attempts: input.maxAttempts,
    available_at_ms: input.availableAt,
    created_at_ms: input.createdAt,
    updated_at_ms: input.updatedAt,
    worker_id: input.workerId ?? null,
    lease_expires_at_ms: input.leaseExpiresAt ?? null,
    heartbeat_at_ms: input.heartbeatAt ?? null,
    dedupe_key: input.dedupeKey,
  });
  function insert(values) {
    const [id, catalogName, type, payload, maxAttempts, availableAt,
      createdAt, dedupeKey] = values;
    const row = {
      id,
      catalogName,
      type,
      payload,
      resultJson: null,
      errorMessage: null,
      attempts: 0,
      maxAttempts,
      availableAt,
      createdAt,
      updatedAt: createdAt,
      workerId: null,
      leaseExpiresAt: null,
      heartbeatAt: null,
      dedupeKey,
      status: 'queued',
    };
    if (dedupeKey !== null && [...tasks.values()].some((task) =>
      task.catalogName === catalogName && task.dedupeKey === dedupeKey &&
      ['queued', 'running'].includes(task.status)
    )) {
      return undefined;
    }
    tasks.set(id, row);
    return encodeTask(row, row.status);
  }
  async function query(sql, values = []) {
    calls.push({ sql, values });
    if (['BEGIN', 'COMMIT', 'ROLLBACK'].includes(sql)) {
      return result();
    }
    if (sql.startsWith('INSERT INTO iceberg_catalog_tasks')) {
      const row = insert(values);
      return result(row ? [row] : []);
    }
    if (sql.startsWith('INSERT INTO iceberg_catalog_maintenance_policies')) {
      const [id, catalogName, type, scopeKey, scope, content, updatedAt] =
        values;
      const key = JSON.stringify([catalogName, type, scopeKey]);
      const current = policies.get(key);
      const row = current
        ? {
          ...current,
          scope_json: scope,
          policy_json: content,
          updated_at_ms: updatedAt,
        }
        : {
          policy_id: id,
          catalog_name: catalogName,
          policy_type: type,
          scope_key: scopeKey,
          scope_json: scope,
          policy_json: content,
          updated_at_ms: updatedAt,
        };
      policies.set(key, row);
      return result([row]);
    }
    if (sql.startsWith(
      'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = $1 AND policy_type',
    )) {
      const [catalogName, type, scopeKey] = values;
      const row = policies.get(JSON.stringify([catalogName, type, scopeKey]));
      return result(row ? [row] : []);
    }
    if (sql.startsWith(
      'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = $1 AND policy_id > $2',
    )) {
      const found = [...policies.values()].filter((row) =>
        row.catalog_name === values[0] && row.policy_id > values[1]
      ).sort((left, right) => left.policy_id.localeCompare(right.policy_id));
      return result(found.slice(0, values[2]));
    }
    if (sql.startsWith(
      'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = $1 AND scope_key IN',
    )) {
      const scopes = new Set(values.slice(1));
      return result([...policies.values()].filter((row) =>
        row.catalog_name === values[0] && scopes.has(row.scope_key)
      ));
    }
    if (sql.startsWith('DELETE FROM iceberg_catalog_maintenance_policies')) {
      const [catalogName, type, scopeKey] = values;
      return result([], Number(policies.delete(
        JSON.stringify([catalogName, type, scopeKey]),
      )));
    }
    if (sql.startsWith('SELECT * FROM iceberg_catalog_tasks') &&
        sql.includes('dedupe_key = $2')) {
      const [catalogName, key] = values;
      const task = [...tasks.values()].find((value) =>
        value.catalogName === catalogName && value.dedupeKey === key &&
        ['queued', 'running'].includes(value.status)
      );
      return result(task ? [encodeTask(task, task.status)] : []);
    }
    if (sql.startsWith('SELECT * FROM iceberg_catalog_tasks') &&
        sql.includes('task_id = $2')) {
      const task = tasks.get(values[1]);
      return result(task?.catalogName === values[0]
        ? [encodeTask(task, task.status)]
        : []);
    }
    if (sql.startsWith('SELECT * FROM iceberg_catalog_tasks')) {
      const filtered = [...tasks.values()].filter((task) =>
        task.catalogName === values[0] &&
        (values.length === 3 || task.status === values[1]) &&
        task.id > values[values.length === 3 ? 1 : 2],
      ).sort((left, right) => left.id.localeCompare(right.id));
      return result(filtered.slice(0, values.at(-1)).map((task) =>
        encodeTask(task, task.status),
      ));
    }
    if (sql.startsWith('SELECT task_type, task_status, COUNT(*)')) {
      const sampledAt = values[1];
      const groups = new Map();
      for (const task of tasks.values()) {
        if (task.catalogName !== values[0]) {
          continue;
        }
        const key = JSON.stringify([task.type, task.status]);
        const group = groups.get(key) ?? {
          task_type: task.type,
          task_status: task.status,
          task_count: 0,
          ready_count: 0,
          oldest_ready_at_ms: null,
        };
        group.task_count++;
        if (task.status === 'queued' && task.availableAt <= sampledAt) {
          group.ready_count++;
          group.oldest_ready_at_ms ??= task.createdAt;
        }
        groups.set(key, group);
      }
      return result([...groups.values()]);
    }
    if (sql.startsWith(
      'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = $1 AND ' +
        'dedupe_key = $2 ORDER BY',
    )) {
      const task = [...tasks.values()].filter((value) =>
        value.catalogName === values[0] && value.dedupeKey === values[1]
      ).sort((left, right) => right.createdAt - left.createdAt ||
        right.id.localeCompare(left.id))[0];
      return result(task ? [encodeTask(task, task.status)] : []);
    }
    if (sql.startsWith(
      "UPDATE iceberg_catalog_tasks SET task_status = 'failed'",
    )) {
      const [message, now, catalogName] = values;
      let updated = 0;
      for (const task of tasks.values()) {
        if (task.catalogName === catalogName && task.status === 'running' &&
            task.leaseExpiresAt <= now && task.attempts >= task.maxAttempts) {
          task.status = 'failed';
          task.errorMessage = message;
          task.updatedAt = now;
          task.workerId = null;
          task.leaseExpiresAt = null;
          task.heartbeatAt = null;
          updated++;
        }
      }
      return result([], updated);
    }
    if (sql.includes('WITH candidate AS')) {
      const [catalogName, now, workerId, leaseExpiresAt, taskTypes] = values;
      const task = [...tasks.values()].filter((item) =>
        item.catalogName === catalogName && item.attempts < item.maxAttempts &&
        (!taskTypes || taskTypes.includes(item.type)) &&
        ((item.status === 'queued' && item.availableAt <= now) ||
          (item.status === 'running' && item.leaseExpiresAt <= now))
      ).sort((left, right) => left.availableAt - right.availableAt ||
        left.createdAt - right.createdAt || left.id.localeCompare(right.id))[0];
      if (!task) {
        return result();
      }
      task.status = 'running';
      task.attempts++;
      task.workerId = workerId;
      task.leaseExpiresAt = leaseExpiresAt;
      task.heartbeatAt = now;
      task.updatedAt = now;
      return result([encodeTask(task, task.status)]);
    }
    if (sql.startsWith(
      'UPDATE iceberg_catalog_tasks SET lease_expires_at_ms',
    )) {
      const [expires, now, catalogName, id, workerId] = values;
      const task = tasks.get(id);
      if (!task || task.catalogName !== catalogName ||
          task.status !== 'running' || task.workerId !== workerId) {
        return result([], 0);
      }
      task.leaseExpiresAt = expires;
      task.heartbeatAt = now;
      task.updatedAt = now;
      return result([], 1);
    }
    if (sql.startsWith(
      "UPDATE iceberg_catalog_tasks SET task_status = 'succeeded'",
    )) {
      const [json, now, catalogName, id, workerId] = values;
      const task = tasks.get(id);
      if (!task || task.catalogName !== catalogName ||
          task.status !== 'running' || task.workerId !== workerId) {
        return result([], 0);
      }
      task.status = 'succeeded';
      task.resultJson = json;
      task.errorMessage = null;
      task.workerId = null;
      task.leaseExpiresAt = null;
      task.heartbeatAt = null;
      task.updatedAt = now;
      return result([], 1);
    }
    if (sql.startsWith('SELECT attempts, max_attempts FROM')) {
      const [catalogName, id, workerId] = values;
      const task = tasks.get(id);
      return result(task?.catalogName === catalogName &&
        task.status === 'running' && task.workerId === workerId
        ? [{ attempts: task.attempts, max_attempts: task.maxAttempts }]
        : []);
    }
    if (sql.startsWith('UPDATE iceberg_catalog_tasks SET task_status = $1')) {
      const [status, message, availableAt, now, catalogName, id, workerId] =
        values;
      const task = tasks.get(id);
      if (!task || task.catalogName !== catalogName ||
          task.status !== 'running' || task.workerId !== workerId) {
        return result([], 0);
      }
      task.status = status;
      task.errorMessage = message;
      task.availableAt = availableAt;
      task.updatedAt = now;
      task.workerId = null;
      task.leaseExpiresAt = null;
      task.heartbeatAt = null;
      return result([], 1);
    }
    if (sql.startsWith(
      "UPDATE iceberg_catalog_tasks SET task_status = 'cancelled'",
    )) {
      const [now, catalogName, id] = values;
      const task = tasks.get(id);
      if (!task || task.catalogName !== catalogName ||
          task.status !== 'queued') {
        return result([], 0);
      }
      task.status = 'cancelled';
      task.updatedAt = now;
      return result([], 1);
    }
    throw new Error(`Unexpected task queue SQL: ${sql}`);
  }
  const client = { query, release() {} };
  const pool = { query, async connect() { return client; } };
  const catalog = new PostgreSQLCatalogTaskQueue(
    pool,
    'warehouse-a',
    'file:///warehouse',
    false,
    false,
  );
  return { calls, catalog, client, pool, tasks };
}

test('PostgreSQL task queue enqueues, deduplicates, pages, and counts tasks',
  async () => {
    const { catalog } = database();
    const input = {
      type: 'table.compact',
      payload: { table: 'events' },
      availableAt: 100,
      dedupeKey: 'compact:events',
    };
    const first = await catalog.enqueueTask(input);
    assert.equal(first.created, true);
    assert.equal(first.task.status, 'queued');
    assert.deepEqual(first.task.payload, { table: 'events' });
    const duplicate = await catalog.enqueueTask(input);
    assert.equal(duplicate.created, false);
    assert.equal(duplicate.task.id, first.task.id);
    await catalog.enqueueTask({
      type: 'table.expire',
      payload: null,
      availableAt: 100,
    });
    const firstPage = await catalog.listTasksPage({
      pageToken: '',
      pageSize: 1,
    });
    const nextPage = await catalog.listTasksPage({
      pageToken: firstPage.nextPageToken,
      pageSize: 1,
    });
    assert.equal(firstPage.values.length, 1);
    assert.equal(nextPage.values.length, 1);
    assert.equal((await catalog.getTask(first.task.id)).id, first.task.id);
    const latest = await catalog.getLatestTaskByDedupeKey(input.dedupeKey);
    assert.equal(latest.id, first.task.id);
    const stats = await catalog.getTaskQueueStats(200);
    assert.equal(stats.catalogName, 'warehouse-a');
    assert.equal(stats.queued, 2);
    assert.equal(stats.ready, 2);
  },
);

test('PostgreSQL maintenance policies merge scopes and page stored rows',
  async () => {
    const { catalog } = database();
    const warehouse = { type: 'warehouse' };
    const namespace = { type: 'namespace', namespace: ['events'] };
    const table = {
      type: 'table',
      identifier: { namespace: ['events'], name: 'records' },
    };
    const root = await catalog.putMaintenancePolicy(
      'system.snapshot-expiry', warehouse, {
        version: '1',
        enabled: true,
        config: {
          'max-snapshot-age-ms': 86_400_000,
          'min-snapshots-to-keep': 1,
        },
      },
    );
    const scoped = await catalog.putMaintenancePolicy(
      'system.snapshot-expiry', namespace, {
        version: '1',
        enabled: true,
        config: { 'max-snapshot-age-ms': 172_800_000 },
      },
    );
    const specific = await catalog.putMaintenancePolicy(
      'system.snapshot-expiry', table, {
        version: '1',
        enabled: false,
        config: { 'cleanup-level': 'all' },
      },
    );
    await catalog.putMaintenancePolicy('system.data-compaction', warehouse, {
      version: '1',
      enabled: true,
      config: { 'target-file-size-bytes': 1024 },
    });

    assert.deepEqual(await catalog.getMaintenancePolicy(
      'system.snapshot-expiry', table,
    ), specific);
    const [expiry] = await catalog.getApplicableMaintenancePolicies(table);
    assert.deepEqual(expiry, {
      type: 'system.snapshot-expiry',
      enabled: false,
      config: {
        'max-snapshot-age-ms': 172_800_000,
        'min-snapshots-to-keep': 1,
        'cleanup-level': 'all',
      },
      appliedAt: 'table',
      policyId: specific.id,
      updatedAt: Math.max(root.updatedAt, scoped.updatedAt, specific.updatedAt),
    });

    const first = await catalog.listMaintenancePoliciesPage({
      pageToken: '', pageSize: 2,
    });
    const second = await catalog.listMaintenancePoliciesPage({
      pageToken: first.nextPageToken, pageSize: 2,
    });
    assert.equal(first.values.length, 2);
    assert.equal(second.values.length, 2);
    assert.notEqual(first.nextPageToken, null);
    assert.equal(second.nextPageToken, null);

    assert.equal(await catalog.deleteMaintenancePolicy(
      'system.snapshot-expiry', namespace,
    ), true);
    assert.equal(await catalog.deleteMaintenancePolicy(
      'system.snapshot-expiry', namespace,
    ), false);
    assert.equal(await catalog.getMaintenancePolicy(
      'system.snapshot-expiry', namespace,
    ), undefined);
  },
);

test('PostgreSQL task queue claims, heartbeats, completes, and retries tasks',
  async () => {
    const { catalog } = database();
    const task = await catalog.enqueueTask({
      type: 'table.compact',
      payload: { table: 'events' },
      availableAt: 0,
      maxAttempts: 1,
    });
    const claimed = await catalog.claimTask('worker-a', 1000, 1000, [
      'table.compact', 'table.compact',
    ]);
    assert.equal(claimed.id, task.task.id);
    assert.equal(claimed.attempts, 1);
    assert.equal(await catalog.heartbeatTask(claimed.id, 'worker-a', 1000),
      true);
    assert.equal(await catalog.heartbeatTask(claimed.id, 'worker-b', 1000),
      false);
    assert.equal(await catalog.completeTask(claimed.id, 'worker-a', {
      metadataLocation: 'file:///warehouse/metadata.json',
    }), true);
    assert.equal(await catalog.completeTask(claimed.id, 'worker-a'), false);
    assert.deepEqual((await catalog.getTask(claimed.id)).result, {
      metadataLocation: 'file:///warehouse/metadata.json',
    });

    const retry = await catalog.enqueueTask({
      type: 'table.expire',
      maxAttempts: 2,
      availableAt: 0,
    });
    const running = await catalog.claimTask('worker-b', 1000, 2000);
    assert.notEqual(running.id, claimed.id);
    assert.equal(await catalog.failTask(running.id, 'worker-b', 'retry', 2000),
      true);
    assert.equal((await catalog.getTask(running.id)).status, 'queued');
    assert.equal((await catalog.getTask(running.id)).availableAt, 32_000);
    assert.equal(await catalog.cancelTask(retry.task.id, 3000), true);
    assert.equal(await catalog.cancelTask(retry.task.id, 3001), false);
  },
);

test(
  'PostgreSQL task completion enqueues atomically and fails exhausted leases',
  async () => {
    const { catalog } = database();
    const parent = await catalog.enqueueTask({
      type: 'table.compact',
      availableAt: 0,
    });
    const claimed = await catalog.claimTask('worker', 1000, 1000);
    assert.equal(await catalog.completeTaskAndEnqueueTask(
      claimed.id,
      'worker',
      { compacted: true },
      {
        type: 'table.expire',
        payload: { table: 'events' },
        availableAt: 100_000,
      },
      1500,
    ), true);
    assert.equal((await catalog.getTask(parent.task.id)).status, 'succeeded');
    assert.equal(await catalog.listTasksPage({ pageToken: '', pageSize: 10 })
      .then(({ values }) => values.length), 2);

    const exhausted = await catalog.enqueueTask({
      type: 'table.cleanup',
      availableAt: 0,
      maxAttempts: 1,
    });
    const stale = await catalog.claimTask('worker', 1000, 2000);
    assert.equal(stale.id, exhausted.task.id);
    assert.equal(await catalog.claimTask('other', 1000, 3000), undefined);
    assert.equal((await catalog.getTask(stale.id)).status, 'failed');
  },
);

test('covers optional and failure paths in the PostgreSQL task queue',
  async () => {
    const { catalog } = database();
    const absentId = '00000000-0000-4000-8000-000000000099';
    assert.equal(await catalog.getTask(absentId), undefined);
    assert.equal(await catalog.getLatestTaskByDedupeKey('missing'), undefined);
    assert.equal((await catalog.listTasksPage({
      pageToken: '',
      pageSize: 1,
      status: 'queued',
    })).values.length, 0);
    assert.equal(await catalog.claimTask('worker', 1000, 100, []), undefined);

    await assert.rejects(
      catalog.getTaskQueueStats(-1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      catalog.getLatestTaskByDedupeKey(' '),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      catalog.cancelTask(absentId, -1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );

    assert.equal(await catalog.completeTaskAndEnqueueTask(
      absentId,
      'worker',
      null,
      { type: 'table.expire', availableAt: 0 },
      100,
    ), false);

    const task = await catalog.enqueueTask({
      type: 'table.compact',
      availableAt: 0,
      maxAttempts: 1,
    });
    const claimed = await catalog.claimTask('worker', 1000, 100);
    assert.equal(claimed.id, task.task.id);
    assert.equal(await catalog.failTask(absentId, 'worker', 'missing', 100),
      false);
    assert.equal(await catalog.failTask(claimed.id, 'worker', 'exhausted', 100),
      true);
    assert.equal((await catalog.getTask(claimed.id)).status, 'failed');

    const { catalog: chained } = database();
    const parent = await chained.enqueueTask({
      type: 'table.compact',
      availableAt: 0,
    });
    const running = await chained.claimTask('worker', 1000, 100);
    assert.equal(await chained.completeTaskAndEnqueueTask(
      running.id,
      'worker',
      { compacted: true },
      {
        type: 'table.expire',
        availableAt: 1000,
        dedupeKey: 'expire:events',
      },
      100,
    ), true);
    assert.equal((await chained.getTask(parent.task.id)).status, 'succeeded');
  },
);

test('covers dedupe enqueue races and maintenance policy write failures',
  async () => {
    const { catalog, client, pool } = database();
    const query = client.query;
    const racedQuery = async (sql, values) => {
      if (sql.startsWith('INSERT INTO iceberg_catalog_tasks') &&
          sql.includes('ON CONFLICT')) {
        return { rows: [], rowCount: 0 };
      }
      return query(sql, values);
    };
    client.query = racedQuery;
    pool.query = racedQuery;
    await assert.rejects(
      catalog.enqueueTask({
        type: 'table.compact',
        availableAt: 0,
        dedupeKey: 'deleted-during-enqueue',
      }),
      { icebergCode: 'INVALID_OPERATION' },
    );

    const { catalog: policyCatalog, pool: policyPool } = database();
    const policyQuery = policyPool.query;
    policyPool.query = async (sql, values) => {
      if (sql.startsWith('INSERT INTO iceberg_catalog_maintenance_policies')) {
        return { rows: [], rowCount: 0 };
      }
      return policyQuery(sql, values);
    };
    await assert.rejects(
      policyCatalog.putMaintenancePolicy(
        'system.data-compaction',
        { type: 'warehouse' },
        { version: '1', enabled: true, config: {} },
      ),
      { icebergCode: 'INVALID_OPERATION' },
    );
  },
);
