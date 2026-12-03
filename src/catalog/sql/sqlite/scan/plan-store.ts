import { fileURLToPath } from 'node:url';
import type { DatabaseSync } from 'node:sqlite';
import { catalogError } from '../../../errors.js';
import type { IcebergRestScanPlanStore } from '../../../server/types.js';

const plansTable = 'iceberg_rest_scan_plans';
const tasksTable = 'iceberg_rest_scan_plan_tasks';
const defaultBusyTimeoutMs = 0;

export interface SQLiteRestScanPlanStoreOptions {
  busyTimeoutMs?: number;
}

export class SQLiteRestScanPlanStore implements IcebergRestScanPlanStore {
  private constructor(private readonly db: DatabaseSync) {}

  static async open(
    database: string | URL,
    options: SQLiteRestScanPlanStoreOptions = {},
  ): Promise<SQLiteRestScanPlanStore> {
    const busyTimeoutMs = options.busyTimeoutMs ?? defaultBusyTimeoutMs;
    if (
      !Number.isSafeInteger(busyTimeoutMs) ||
      busyTimeoutMs < 0 ||
      busyTimeoutMs > 0x7fffffff
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid SQLite scan plan busy timeout',
      );
    }
    const { DatabaseSync } = await import('node:sqlite');
    const filename = database instanceof URL
      ? fileURLToPath(database)
      : database;
    const db = new DatabaseSync(filename);
    try {
      db.exec('PRAGMA busy_timeout = ' + busyTimeoutMs);
      db.exec('PRAGMA foreign_keys = ON');
      db.exec(
        `CREATE TABLE IF NOT EXISTS ${plansTable} (` +
          'plan_id TEXT PRIMARY KEY, value TEXT NOT NULL, ' +
          'expires_at INTEGER NOT NULL);' +
          `CREATE INDEX IF NOT EXISTS ${plansTable}_expiry ` +
          `ON ${plansTable} (expires_at);` +
          `CREATE TABLE IF NOT EXISTS ${tasksTable} (` +
          'task_id TEXT PRIMARY KEY, plan_id TEXT NOT NULL ' +
          `REFERENCES ${plansTable} (plan_id) ON DELETE CASCADE);` +
          `CREATE INDEX IF NOT EXISTS ${tasksTable}_plan ` +
          `ON ${tasksTable} (plan_id);`,
      );
      return new SQLiteRestScanPlanStore(db);
    } catch (error) {
      db.close();
      throw error;
    }
  }

  async put(
    planId: string,
    value: string,
    taskIds: readonly string[],
    expiresAt: number,
  ): Promise<void> {
    validatePlan(planId, value, expiresAt);
    this.withTransaction(() => {
      this.removeExpired();
      this.db.prepare(
        `INSERT INTO ${plansTable} (plan_id, value, expires_at) ` +
          'VALUES (?, ?, ?)',
      ).run(planId, value, expiresAt);
      const insertTask = this.db.prepare(
        `INSERT INTO ${tasksTable} (task_id, plan_id) VALUES (?, ?)`,
      );
      for (const taskId of taskIds) {
        if (typeof taskId !== 'string' || !taskId) {
          throw catalogError('INVALID_ARGUMENT', 'Invalid scan task ID');
        }
        insertTask.run(taskId, planId);
      }
    });
  }

  async get(planId: string): Promise<string | undefined> {
    this.removeExpired();
    const row = this.db.prepare(
      `SELECT value FROM ${plansTable} WHERE plan_id = ?`,
    ).get(planId);
    if (!row) {
      return;
    }
    if (typeof row.value !== 'string') {
      throw catalogError('INTERNAL_ERROR', 'Invalid scan plan row');
    }
    return row.value;
  }

  async getTask(taskId: string): Promise<{
    planId: string;
    value: string;
  } | undefined> {
    this.removeExpired();
    const row = this.db.prepare(
      `SELECT plans.plan_id AS planId, plans.value AS value ` +
        `FROM ${tasksTable} AS tasks JOIN ${plansTable} AS plans ` +
        'ON plans.plan_id = tasks.plan_id WHERE tasks.task_id = ?',
    ).get(taskId);
    if (!row) {
      return;
    }
    if (typeof row.planId !== 'string' || typeof row.value !== 'string') {
      throw catalogError('INTERNAL_ERROR', 'Invalid scan task row');
    }
    return { planId: row.planId, value: row.value };
  }

  async delete(planId: string): Promise<void> {
    this.withTransaction(() => {
      this.db.prepare(
        `DELETE FROM ${plansTable} WHERE plan_id = ?`,
      ).run(planId);
    });
  }

  close(): void {
    this.db.close();
  }

  private removeExpired(): void {
    this.db.prepare(
      `DELETE FROM ${plansTable} WHERE expires_at <= ?`,
    ).run(Date.now());
  }

  private withTransaction(work: () => void): void {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      work();
      this.db.exec('COMMIT');
    } catch (error) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        /* SQLite can roll back failed statements itself. */
      }
      throw error;
    }
  }
}

function validatePlan(
  planId: string,
  value: string,
  expiresAt: number,
): void {
  if (typeof planId !== 'string' || !planId || typeof value !== 'string') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid REST scan plan');
  }
  if (!Number.isSafeInteger(expiresAt) || expiresAt <= Date.now()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid REST scan plan expiry');
  }
}
