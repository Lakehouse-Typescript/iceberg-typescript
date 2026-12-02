import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { PostgreSQLRestScanPlanStore } from
  '../../dist/catalog/sql/postgres/rest-scan-plan-store.js';
import { SQLiteRestScanPlanStore } from
  '../../dist/catalog/sql/sqlite/rest-scan-plan-store.js';

class MemoryPostgreSQL {
  plans = new Map();
  tasks = new Map();
  snapshot;

  async query(sql, values = []) {
    if (sql === 'BEGIN') {
      this.snapshot = structuredClone({
        plans: [...this.plans],
        tasks: [...this.tasks],
      });
      return { rows: [], rowCount: null };
    }
    if (sql === 'COMMIT') {
      this.snapshot = undefined;
      return { rows: [], rowCount: null };
    }
    if (sql === 'ROLLBACK') {
      if (this.snapshot) {
        this.plans = new Map(this.snapshot.plans);
        this.tasks = new Map(this.snapshot.tasks);
      }
      this.snapshot = undefined;
      return { rows: [], rowCount: null };
    }
    if (sql.startsWith('CREATE TABLE') || sql.startsWith('CREATE INDEX')) {
      return { rows: [], rowCount: null };
    }
    if (sql.startsWith('SELECT pg_advisory_xact_lock')) {
      return { rows: [], rowCount: null };
    }
    if (sql.startsWith('DELETE FROM iceberg_rest_scan_plans')) {
      for (const [id, plan] of this.plans) {
        if (plan.expiresAt <= values[0] || id === values[0]) {
          this.plans.delete(id);
          for (const [taskId, planId] of this.tasks) {
            if (planId === id) {
              this.tasks.delete(taskId);
            }
          }
        }
      }
      return { rows: [], rowCount: null };
    }
    if (sql.startsWith('INSERT INTO iceberg_rest_scan_plans')) {
      const [id, value, expiresAt] = values;
      if (this.plans.has(id)) {
        throw new Error('duplicate plan');
      }
      this.plans.set(id, { value, expiresAt });
      return { rows: [], rowCount: 1 };
    }
    if (sql.startsWith('INSERT INTO iceberg_rest_scan_plan_tasks')) {
      const [taskId, planId] = values;
      if (this.tasks.has(taskId)) {
        throw new Error('duplicate task');
      }
      this.tasks.set(taskId, planId);
      return { rows: [], rowCount: 1 };
    }
    if (sql.startsWith('SELECT value FROM iceberg_rest_scan_plans')) {
      const value = this.plans.get(values[0])?.value;
      return { rows: value === undefined ? [] : [{ value }], rowCount: null };
    }
    if (sql.startsWith('SELECT plans.plan_id AS')) {
      const planId = this.tasks.get(values[0]);
      const value = planId && this.plans.get(planId)?.value;
      return {
        rows: value === undefined ? [] : [{ planId, value }],
        rowCount: null,
      };
    }
    throw new Error('Unexpected PostgreSQL query: ' + sql);
  }

  async connect() {
    return { query: this.query.bind(this), release() {} };
  }
}

async function checkStore(store, expire) {
  const expiry = Date.now() + 60_000;
  await store.put('plan-a', '{"ok":true}', ['task-a', 'task-b'], expiry);
  assert.equal(await store.get('plan-a'), '{"ok":true}');
  assert.deepEqual(await store.getTask('task-a'), {
    planId: 'plan-a',
    value: '{"ok":true}',
  });
  assert.equal(await store.getTask('missing'), undefined);
  assert.equal(await store.get('missing'), undefined);
  await assert.rejects(
    store.put('plan-b', '{}', ['task-c', ''], expiry),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.equal(await store.get('plan-b'), undefined);
  await assert.rejects(store.put('plan-a', '{}', [], expiry));
  await store.delete('plan-a');
  assert.equal(await store.get('plan-a'), undefined);
  assert.equal(await store.getTask('task-a'), undefined);

  await store.put('expired', '{}', ['expired-task'], expiry);
  expire('expired');
  assert.equal(await store.get('expired'), undefined);
  assert.equal(await store.getTask('expired-task'), undefined);
}

test('SQLite scan plan store keeps task lookup atomic and expires stale plans',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-scan-plans-'));
    const store = await SQLiteRestScanPlanStore.open(
      pathToFileURL(join(root, 'plans.sqlite')),
      {
      busyTimeoutMs: 100,
      },
    );
    t.after(async () => {
      store.close();
      await rm(root, { recursive: true, force: true });
    });
    await checkStore(store, (planId) => store.db.prepare(
      'UPDATE iceberg_rest_scan_plans SET expires_at = ? WHERE plan_id = ?',
    ).run(Date.now() - 1, planId));
    await assert.rejects(
      SQLiteRestScanPlanStore.open(':memory:', { busyTimeoutMs: -1 }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(SQLiteRestScanPlanStore.open(root));
    await assert.rejects(
      store.put('', '{}', [], Date.now() + 1_000),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      store.put('invalid-expiry', '{}', [], Date.now()),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  });

test('PostgreSQL scan plan store shares the SQLite persistence contract',
  async () => {
    const pool = new MemoryPostgreSQL();
    const store = await PostgreSQLRestScanPlanStore.open(pool);
    await checkStore(store, (planId) => {
      pool.plans.get(planId).expiresAt = Date.now() - 1;
    });
    await assert.rejects(
      store.put('', '{}', [], Date.now() + 1_000),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      store.put('invalid-expiry', '{}', [], Date.now()),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  });
