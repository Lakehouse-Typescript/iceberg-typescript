import { catalogError } from '../../../errors.js';
import type { IcebergRestScanPlanStore } from '../../../server/types.js';
import { transaction } from '../database.js';
import type { PostgreSQLPool, PostgreSQLQueries } from '../database.js';

const plansTable = 'iceberg_rest_scan_plans';
const tasksTable = 'iceberg_rest_scan_plan_tasks';

export class PostgreSQLRestScanPlanStore implements IcebergRestScanPlanStore {
  private constructor(private readonly pool: PostgreSQLPool) {}

  static async open(
    pool: PostgreSQLPool,
  ): Promise<PostgreSQLRestScanPlanStore> {
    await transaction(pool, async (client) => {
      await client.query(
        "SELECT pg_advisory_xact_lock(hashtext('Iceberg REST scan plans'), " +
          'hashtext(current_schema()))',
      );
      await client.query(
        `CREATE TABLE IF NOT EXISTS ${plansTable} (` +
          'plan_id TEXT PRIMARY KEY, value TEXT NOT NULL, ' +
          'expires_at BIGINT NOT NULL)',
      );
      await client.query(
        `CREATE INDEX IF NOT EXISTS ${plansTable}_expiry ` +
          `ON ${plansTable} (expires_at)`,
      );
      await client.query(
        `CREATE TABLE IF NOT EXISTS ${tasksTable} (` +
          'task_id TEXT PRIMARY KEY, plan_id TEXT NOT NULL ' +
          `REFERENCES ${plansTable} (plan_id) ON DELETE CASCADE)`,
      );
      await client.query(
        `CREATE INDEX IF NOT EXISTS ${tasksTable}_plan ` +
          `ON ${tasksTable} (plan_id)`,
      );
    });
    return new PostgreSQLRestScanPlanStore(pool);
  }

  async put(
    planId: string,
    value: string,
    taskIds: readonly string[],
    expiresAt: number,
  ): Promise<void> {
    validatePlan(planId, value, expiresAt);
    await transaction(this.pool, async (client) => {
      await removeExpired(client);
      await client.query(
        `INSERT INTO ${plansTable} (plan_id, value, expires_at) ` +
          'VALUES ($1, $2, $3)',
        [planId, value, expiresAt],
      );
      for (const taskId of taskIds) {
        if (typeof taskId !== 'string' || !taskId) {
          throw catalogError('INVALID_ARGUMENT', 'Invalid scan task ID');
        }
        await client.query(
          `INSERT INTO ${tasksTable} (task_id, plan_id) VALUES ($1, $2)`,
          [taskId, planId],
        );
      }
    });
  }

  async get(planId: string): Promise<string | undefined> {
    return transaction(this.pool, async (client) => {
      await removeExpired(client);
      const { rows } = await client.query(
        `SELECT value FROM ${plansTable} WHERE plan_id = $1`,
        [planId],
      );
      const value = rows[0]?.value;
      if (value !== undefined && typeof value !== 'string') {
        throw catalogError(
          'INTERNAL_ERROR', 'Invalid stored REST scan plan value',
        );
      }
      return value;
    });
  }

  async getTask(taskId: string): Promise<{
    planId: string;
    value: string;
  } | undefined> {
    return transaction(this.pool, async (client) => {
      await removeExpired(client);
      const { rows } = await client.query(
        `SELECT plans.plan_id AS "planId", plans.value AS value ` +
          `FROM ${tasksTable} AS tasks JOIN ${plansTable} AS plans ` +
          'ON plans.plan_id = tasks.plan_id WHERE tasks.task_id = $1',
        [taskId],
      );
      const row = rows[0];
      if (!row) {
        return;
      }
      if (typeof row.planId !== 'string' || typeof row.value !== 'string') {
        throw catalogError(
          'INTERNAL_ERROR', 'Invalid stored REST scan task',
        );
      }
      return { planId: row.planId, value: row.value };
    });
  }

  async delete(planId: string): Promise<void> {
    await transaction(this.pool, async (client) => {
      await client.query(
        `DELETE FROM ${plansTable} WHERE plan_id = $1`,
        [planId],
      );
    });
  }
}

async function removeExpired(client: PostgreSQLQueries): Promise<void> {
  await client.query(
    `DELETE FROM ${plansTable} WHERE expires_at <= $1`,
    [Date.now()],
  );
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
