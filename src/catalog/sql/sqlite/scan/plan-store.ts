import type { DatabaseSync } from 'node:sqlite';
import { catalogError } from '../../../errors.js';
import {
  restScanPlanTables,
  validateRestScanPlan,
  validateRestScanTaskId,
} from '../../scan/plan-store.js';
import { withSQLiteTransaction } from '../transaction.js';
import {
  defaultSQLiteBusyTimeoutMs,
  openSQLiteDatabase,
  validateSQLiteBusyTimeout,
} from '../open.js';
import type { IcebergRestScanPlanStore } from '../../../server/types.js';

const { plans: plansTable, tasks: tasksTable } = restScanPlanTables;

export interface SQLiteRestScanPlanStoreOptions {
  busyTimeoutMs?: number;
}

/** Persists deferred REST scan plans and task tokens in SQLite. */
export class SQLiteRestScanPlanStore implements IcebergRestScanPlanStore {
  private constructor(private readonly db: DatabaseSync) {}

  static async open(
    database: string | URL,
    options: SQLiteRestScanPlanStoreOptions = {},
  ): Promise<SQLiteRestScanPlanStore> {
    const busyTimeoutMs = validateSQLiteBusyTimeout(
      options.busyTimeoutMs ?? defaultSQLiteBusyTimeoutMs,
      'scan plan',
    );
    const { db } = await openSQLiteDatabase(database);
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
    validateRestScanPlan(planId, value, expiresAt);
    withSQLiteTransaction(this.db, () => {
      this.removeExpired();
      this.db.prepare(
        `INSERT INTO ${plansTable} (plan_id, value, expires_at) ` +
          'VALUES (?, ?, ?)',
      ).run(planId, value, expiresAt);
      const insertTask = this.db.prepare(
        `INSERT INTO ${tasksTable} (task_id, plan_id) VALUES (?, ?)`,
      );
      for (const taskId of taskIds) {
        validateRestScanTaskId(taskId);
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
    withSQLiteTransaction(this.db, () => {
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
}
