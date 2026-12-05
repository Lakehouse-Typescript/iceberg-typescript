import { catalogError } from '../../../errors.js';
import {
  catalogTaskPage,
  catalogTaskQueueStats,
  catalogTaskRow,
  defaultTaskLeaseMs,
  retryDelayMs,
  serializeTaskResult,
  taskErrorMessage,
  validateEnqueuedTask,
  validateTaskClaim,
  validateTaskId,
  validateTaskPageOptions,
  validateTaskTypes,
} from '../../tasks/index.js';
import type {
  CatalogTask,
  CatalogTaskPage,
  CatalogTaskPageOptions,
  CatalogTaskQueueStats,
  EnqueueCatalogTask,
} from '../../tasks/index.js';
import {
  applicableMaintenancePolicyScopeHashes,
  maintenancePolicyPage,
  maintenancePolicyRow as policyRow,
  maintenancePolicyScopeHash,
  normalizeMaintenancePolicyContent,
  normalizeMaintenancePolicyScope,
  normalizeMaintenancePolicyType,
  newMaintenancePolicyId,
  resolveApplicablePolicies,
  validateMaintenancePolicyPageOptions,
} from '../../maintenance/policies.js';
import type {
  CatalogApplicableMaintenancePolicy,
  CatalogMaintenancePolicy,
  CatalogMaintenancePolicyContent,
  CatalogMaintenancePolicyPage,
  CatalogMaintenancePolicyPageOptions,
  CatalogMaintenancePolicyScope,
  CatalogMaintenancePolicyType,
} from '../../maintenance/policies.js';
import { transaction } from '../database.js';
import type { PostgreSQLQueries } from '../database.js';
import { PostgreSQLCatalogMaintenanceChanges }
  from '../maintenance/changes.js';

export class PostgreSQLCatalogTaskQueue extends
  PostgreSQLCatalogMaintenanceChanges
{
  /** @internal */
  async enqueueTask(
    input: EnqueueCatalogTask,
  ): Promise<{ task: CatalogTask; created: boolean }> {
    const task = validateEnqueuedTask(input);
    return transaction(this.pool, async (client) => {
      const inserted = task.dedupeKey === null
        ? await insertTask(client, this.name, task)
        : await insertDedupeTask(client, this.name, task);
      if (inserted) {
        return { task: catalogTaskRow(inserted), created: true };
      }
      const existing = await client.query(
        'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = $1 AND ' +
          'dedupe_key = $2 AND task_status IN (\'queued\', \'running\')',
        [this.name, task.dedupeKey],
      );
      if (!existing.rows[0]) {
        throw catalogError(
          'INVALID_OPERATION', 'Catalog task was not stored',
        );
      }
      return { task: catalogTaskRow(existing.rows[0]), created: false };
    });
  }

  /** @internal */
  async listTasksPage(
    options: CatalogTaskPageOptions,
  ): Promise<CatalogTaskPage> {
    const { after, scope } = validateTaskPageOptions(options, this.name);
    const values = options.status === undefined
      ? [this.name, after, options.pageSize + 1]
      : [this.name, options.status, after, options.pageSize + 1];
    const statusFilter = options.status === undefined
      ? ''
      : 'task_status = $2 AND ';
    const afterIndex = options.status === undefined ? '$2' : '$3';
    const limitIndex = options.status === undefined ? '$3' : '$4';
    const { rows } = await this.pool.query(
      'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = $1 AND ' +
        statusFilter + 'task_id > ' + afterIndex + ' ORDER BY task_id LIMIT ' +
        limitIndex,
      values,
    );
    return catalogTaskPage(rows, options, scope);
  }

  /** @internal */
  async getTask(taskId: string): Promise<CatalogTask | undefined> {
    validateTaskId(taskId);
    const { rows } = await this.pool.query(
      'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = $1 AND ' +
        'task_id = $2',
      [this.name, taskId],
    );
    return rows[0] ? catalogTaskRow(rows[0]) : undefined;
  }

  /** @internal */
  async getTaskQueueStats(
    sampledAt = Date.now(),
  ): Promise<CatalogTaskQueueStats> {
    if (!Number.isSafeInteger(sampledAt) || sampledAt < 0) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid task queue stats');
    }
    const { rows } = await this.pool.query(
      'SELECT task_type, task_status, COUNT(*) AS task_count, ' +
        'SUM(CASE WHEN task_status = \'queued\' AND available_at_ms <= $2 ' +
        'THEN 1 ELSE 0 END) AS ready_count, ' +
        'MIN(CASE WHEN task_status = \'queued\' AND available_at_ms <= $2 ' +
        'THEN created_at_ms ELSE NULL END) AS oldest_ready_at_ms ' +
        'FROM iceberg_catalog_tasks WHERE catalog_name = $1 ' +
        'GROUP BY task_type, task_status',
      [this.name, sampledAt],
    );
    return catalogTaskQueueStats(rows, this.name, sampledAt);
  }

  /** @internal */
  async getLatestTaskByDedupeKey(
    dedupeKey: string,
  ): Promise<CatalogTask | undefined> {
    if (typeof dedupeKey !== 'string' || !dedupeKey.trim()) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid task dedupe key');
    }
    const { rows } = await this.pool.query(
      'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = $1 AND ' +
        'dedupe_key = $2 ORDER BY created_at_ms DESC, task_id DESC LIMIT 1',
      [this.name, dedupeKey],
    );
    return rows[0] ? catalogTaskRow(rows[0]) : undefined;
  }

  /** @internal */
  async putMaintenancePolicy(
    rawType: CatalogMaintenancePolicyType,
    rawScope: CatalogMaintenancePolicyScope,
    rawContent: CatalogMaintenancePolicyContent,
  ): Promise<CatalogMaintenancePolicy> {
    const type = normalizeMaintenancePolicyType(rawType);
    const scope = normalizeMaintenancePolicyScope(rawScope);
    const content = normalizeMaintenancePolicyContent(type, rawContent);
    const scopeJson = JSON.stringify(scope);
    const scopeKey = maintenancePolicyScopeHash(scope);
    const updatedAt = Date.now();
    const { rows } = await this.pool.query(
      'INSERT INTO iceberg_catalog_maintenance_policies (' +
        'policy_id, catalog_name, policy_type, scope_key, scope_json, ' +
        'policy_json, updated_at_ms) VALUES ($1, $2, $3, $4, $5, $6, $7) ' +
        'ON CONFLICT (catalog_name, policy_type, scope_key) DO UPDATE SET ' +
        'scope_json = EXCLUDED.scope_json, ' +
        'policy_json = EXCLUDED.policy_json, ' +
        'updated_at_ms = EXCLUDED.updated_at_ms RETURNING *',
      [
        newMaintenancePolicyId(),
        this.name,
        type,
        scopeKey,
        scopeJson,
        JSON.stringify(content),
        updatedAt,
      ],
    );
    if (!rows[0]) {
      throw catalogError(
        'INVALID_OPERATION', 'Maintenance policy was not stored',
      );
    }
    return policyRow(rows[0]);
  }

  /** @internal */
  async getMaintenancePolicy(
    rawType: CatalogMaintenancePolicyType,
    rawScope: CatalogMaintenancePolicyScope,
  ): Promise<CatalogMaintenancePolicy | undefined> {
    const type = normalizeMaintenancePolicyType(rawType);
    const scope = normalizeMaintenancePolicyScope(rawScope);
    const { rows } = await this.pool.query(
      'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = $1 AND policy_type = $2 AND scope_key = $3',
      [this.name, type, maintenancePolicyScopeHash(scope)],
    );
    return rows[0] ? policyRow(rows[0]) : undefined;
  }

  /** @internal */
  async deleteMaintenancePolicy(
    rawType: CatalogMaintenancePolicyType,
    rawScope: CatalogMaintenancePolicyScope,
  ): Promise<boolean> {
    const type = normalizeMaintenancePolicyType(rawType);
    const scope = normalizeMaintenancePolicyScope(rawScope);
    const result = await this.pool.query(
      'DELETE FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = $1 AND policy_type = $2 AND scope_key = $3',
      [this.name, type, maintenancePolicyScopeHash(scope)],
    );
    return result.rowCount === 1;
  }

  /** @internal */
  async listMaintenancePoliciesPage(
    options: CatalogMaintenancePolicyPageOptions,
  ): Promise<CatalogMaintenancePolicyPage> {
    const { after, scope } = validateMaintenancePolicyPageOptions(
      options, this.name,
    );
    const { rows } = await this.pool.query(
      'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = $1 AND policy_id > $2 ORDER BY policy_id LIMIT $3',
      [this.name, after, options.pageSize + 1],
    );
    return maintenancePolicyPage(rows, options, scope);
  }

  async getApplicableMaintenancePolicies(
    requestedScope: CatalogMaintenancePolicyScope,
  ): Promise<readonly CatalogApplicableMaintenancePolicy[]> {
    const scope = normalizeMaintenancePolicyScope(requestedScope);
    const scopeKeys = applicableMaintenancePolicyScopeHashes(scope);
    const placeholders = scopeKeys.map((_, index) => '$' + (index + 2));
    const { rows } = await this.pool.query(
      'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = $1 AND scope_key IN (' +
        placeholders.join(', ') + ')',
      [this.name, ...scopeKeys],
    );
    return resolveApplicablePolicies(rows.map(policyRow), scope);
  }

  /** @internal */
  async claimTask(
    workerId: string,
    leaseMs = defaultTaskLeaseMs,
    now = Date.now(),
    requestedTaskTypes?: readonly string[],
  ): Promise<CatalogTask | undefined> {
    validateTaskClaim(workerId, leaseMs, now);
    const taskTypes = validateTaskTypes(requestedTaskTypes);
    if (taskTypes && taskTypes.length === 0) {
      return;
    }
    return transaction(this.pool, async (client) => {
      await client.query(
        'UPDATE iceberg_catalog_tasks SET task_status = \'failed\', ' +
          'error_message = $1, updated_at_ms = $2, worker_id = NULL, ' +
          'lease_expires_at_ms = NULL, heartbeat_at_ms = NULL ' +
          'WHERE catalog_name = $3 AND task_status = \'running\' AND ' +
          'lease_expires_at_ms <= $2 AND attempts >= max_attempts',
        [
          'Worker lease expired after maximum attempts',
          now,
          this.name,
        ],
      );
      const { rows } = await client.query(
        'WITH candidate AS (' +
          'SELECT task_id FROM iceberg_catalog_tasks ' +
          'WHERE catalog_name = $1 AND ' +
          '($5::text[] IS NULL OR task_type = ANY($5::text[])) AND ' +
          'attempts < max_attempts AND (' +
          '(task_status = \'queued\' AND available_at_ms <= $2) OR ' +
          '(task_status = \'running\' AND lease_expires_at_ms <= $2)) ' +
          'ORDER BY available_at_ms, created_at_ms, task_id ' +
          'FOR UPDATE SKIP LOCKED LIMIT 1) ' +
          'UPDATE iceberg_catalog_tasks AS task SET ' +
          'task_status = \'running\', attempts = task.attempts + 1, ' +
          'worker_id = $3, lease_expires_at_ms = $4, heartbeat_at_ms = $2, ' +
          'updated_at_ms = $2 FROM candidate ' +
          'WHERE task.task_id = candidate.task_id RETURNING task.*',
        [this.name, now, workerId, now + leaseMs, taskTypes ?? null],
      );
      return rows[0] ? catalogTaskRow(rows[0]) : undefined;
    });
  }

  /** @internal */
  async heartbeatTask(
    taskId: string,
    workerId: string,
    leaseMs = defaultTaskLeaseMs,
    now = Date.now(),
  ): Promise<boolean> {
    validateTaskId(taskId);
    validateTaskClaim(workerId, leaseMs, now);
    const result = await this.pool.query(
      'UPDATE iceberg_catalog_tasks SET lease_expires_at_ms = $1, ' +
        'heartbeat_at_ms = $2, updated_at_ms = $2 WHERE catalog_name = $3 ' +
        'AND task_id = $4 AND task_status = \'running\' AND worker_id = $5',
      [now + leaseMs, now, this.name, taskId, workerId],
    );
    return result.rowCount === 1;
  }

  /** @internal */
  async completeTask(
    taskId: string,
    workerId: string,
    result?: unknown,
    now = Date.now(),
  ): Promise<boolean> {
    validateTaskId(taskId);
    validateTaskClaim(workerId, defaultTaskLeaseMs, now);
    const resultJson = serializeTaskResult(result);
    const updated = await this.pool.query(
      'UPDATE iceberg_catalog_tasks SET task_status = \'succeeded\', ' +
        'result_json = $1, error_message = NULL, worker_id = NULL, ' +
        'lease_expires_at_ms = NULL, heartbeat_at_ms = NULL, ' +
        'updated_at_ms = $2 WHERE catalog_name = $3 AND task_id = $4 AND ' +
        'task_status = \'running\' AND worker_id = $5',
      [resultJson, now, this.name, taskId, workerId],
    );
    return updated.rowCount === 1;
  }

  /** @internal */
  async completeTaskAndEnqueueTask(
    taskId: string,
    workerId: string,
    result: unknown,
    nextTaskInput: EnqueueCatalogTask,
    now = Date.now(),
  ): Promise<boolean> {
    validateTaskId(taskId);
    validateTaskClaim(workerId, defaultTaskLeaseMs, now);
    const resultJson = serializeTaskResult(result);
    const nextTask = validateEnqueuedTask(nextTaskInput, now);
    return transaction(this.pool, async (client) => {
      const completed = await client.query(
        'UPDATE iceberg_catalog_tasks SET task_status = \'succeeded\', ' +
          'result_json = $1, error_message = NULL, worker_id = NULL, ' +
          'lease_expires_at_ms = NULL, heartbeat_at_ms = NULL, ' +
          'updated_at_ms = $2 WHERE catalog_name = $3 AND task_id = $4 AND ' +
          'task_status = \'running\' AND worker_id = $5',
        [resultJson, now, this.name, taskId, workerId],
      );
      if (completed.rowCount !== 1) {
        return false;
      }
      if (nextTask.dedupeKey === null) {
        await insertTask(client, this.name, nextTask);
      } else {
        await insertDedupeTask(client, this.name, nextTask);
      }
      return true;
    });
  }

  /** @internal */
  async failTask(
    taskId: string,
    workerId: string,
    error: unknown,
    now = Date.now(),
  ): Promise<boolean> {
    validateTaskId(taskId);
    validateTaskClaim(workerId, defaultTaskLeaseMs, now);
    const message = taskErrorMessage(error);
    return transaction(this.pool, async (client) => {
      const { rows } = await client.query(
        'SELECT attempts, max_attempts FROM iceberg_catalog_tasks ' +
          'WHERE catalog_name = $1 AND task_id = $2 AND ' +
          'task_status = \'running\' AND worker_id = $3 FOR UPDATE',
        [this.name, taskId, workerId],
      );
      const row = rows[0];
      if (!row) {
        return false;
      }
      const attempts = Number(row.attempts);
      const maxAttempts = Number(row.max_attempts);
      const retry = attempts < maxAttempts;
      const status = retry ? 'queued' : 'failed';
      const availableAt = retry ? now + retryDelayMs(attempts) : now;
      const updated = await client.query(
        'UPDATE iceberg_catalog_tasks SET task_status = $1, ' +
          'error_message = $2, available_at_ms = $3, worker_id = NULL, ' +
          'lease_expires_at_ms = NULL, heartbeat_at_ms = NULL, ' +
          'updated_at_ms = $4 WHERE catalog_name = $5 AND task_id = $6 AND ' +
          'task_status = \'running\' AND worker_id = $7',
        [status, message, availableAt, now, this.name, taskId, workerId],
      );
      return updated.rowCount === 1;
    });
  }

  /** @internal */
  async cancelTask(taskId: string, now = Date.now()): Promise<boolean> {
    validateTaskId(taskId);
    if (!Number.isSafeInteger(now) || now < 0) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid task cancellation');
    }
    const updated = await this.pool.query(
      'UPDATE iceberg_catalog_tasks SET task_status = \'cancelled\', ' +
        'updated_at_ms = $1, worker_id = NULL, lease_expires_at_ms = NULL, ' +
        'heartbeat_at_ms = NULL WHERE catalog_name = $2 AND task_id = $3 ' +
        'AND task_status = \'queued\'',
      [now, this.name, taskId],
    );
    return updated.rowCount === 1;
  }
}

async function insertTask(
  client: PostgreSQLQueries,
  catalogName: string,
  task: ReturnType<typeof validateEnqueuedTask>,
): Promise<Record<string, unknown> | undefined> {
  const { rows } = await client.query(
    'INSERT INTO iceberg_catalog_tasks (' +
      'task_id, catalog_name, task_type, task_status, payload_json, ' +
      'attempts, max_attempts, available_at_ms, created_at_ms, ' +
      'updated_at_ms, dedupe_key) ' +
      'VALUES ($1, $2, $3, \'queued\', $4, 0, $5, $6, $7, $7, $8) ' +
      'RETURNING *',
    [
      task.id,
      catalogName,
      task.type,
      task.payload,
      task.maxAttempts,
      task.availableAt,
      task.createdAt,
      task.dedupeKey,
    ],
  );
  return rows[0];
}

async function insertDedupeTask(
  client: PostgreSQLQueries,
  catalogName: string,
  task: ReturnType<typeof validateEnqueuedTask>,
): Promise<Record<string, unknown> | undefined> {
  const { rows } = await client.query(
    'INSERT INTO iceberg_catalog_tasks (' +
      'task_id, catalog_name, task_type, task_status, payload_json, ' +
      'attempts, max_attempts, available_at_ms, created_at_ms, ' +
      'updated_at_ms, dedupe_key) ' +
      'VALUES ($1, $2, $3, \'queued\', $4, 0, $5, $6, $7, $7, $8) ' +
      'ON CONFLICT (catalog_name, dedupe_key) ' +
      'WHERE dedupe_key IS NOT NULL AND task_status IN ' +
      '(\'queued\', \'running\') DO NOTHING RETURNING *',
    [
      task.id,
      catalogName,
      task.type,
      task.payload,
      task.maxAttempts,
      task.availableAt,
      task.createdAt,
      task.dedupeKey,
    ],
  );
  return rows[0];
}
