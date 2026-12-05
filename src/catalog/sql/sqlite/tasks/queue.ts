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
  maintenanceChangeId,
  maintenanceChangePage,
  validateMaintenanceChangePageOptions,
} from '../../maintenance/changes.js';
import {
  catalogChangeEventPage,
  catalogChangeEventScope,
  decodeCatalogChangeEventCursor,
  validateCatalogChangeEventPageOptions,
} from '../../events/events.js';
import type {
  CatalogMaintenanceChangePage,
  CatalogMaintenanceChangePageOptions,
} from '../../maintenance/changes.js';
import type {
  CatalogChangeEventPage,
  CatalogChangeEventPageOptions,
} from '../../events/events.js';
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
import { SQLiteCatalogTables } from '../tables/index.js';

export class SQLiteCatalogTaskQueue extends SQLiteCatalogTables
{
  /** @internal */
  enqueueTask(
    input: EnqueueCatalogTask,
  ): Promise<{ task: CatalogTask; created: boolean }> {
    const task = validateEnqueuedTask(input);
    return Promise.resolve(this.withTransaction(() => {
      if (task.dedupeKey !== null) {
        const existing = this.db.prepare(
          'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = ? AND ' +
            'dedupe_key = ? AND task_status IN (\'queued\', \'running\')',
        ).get(this.name, task.dedupeKey);
        if (existing) {
          return { task: catalogTaskRow(existing), created: false };
        }
      }
      this.db.prepare(
        'INSERT INTO iceberg_catalog_tasks (' +
          'task_id, catalog_name, task_type, task_status, payload_json, ' +
          'attempts, max_attempts, available_at_ms, created_at_ms, ' +
          'updated_at_ms, dedupe_key) ' +
          'VALUES (?, ?, ?, \'queued\', ?, 0, ?, ?, ?, ?, ?)',
      ).run(
        task.id,
        this.name,
        task.type,
        task.payload,
        task.maxAttempts,
        task.availableAt,
        task.createdAt,
        task.createdAt,
        task.dedupeKey,
      );
      const inserted = this.db.prepare(
        'SELECT * FROM iceberg_catalog_tasks WHERE task_id = ?',
      ).get(task.id);
      if (!inserted) {
        throw catalogError(
          'INVALID_OPERATION', 'Catalog task was not stored',
        );
      }
      return { task: catalogTaskRow(inserted), created: true };
    }));
  }

  /** @internal */
  listTasksPage(options: CatalogTaskPageOptions): CatalogTaskPage {
    const { after, scope } = validateTaskPageOptions(options, this.name);
    const rows = options.status === undefined
      ? this.db.prepare(
        'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = ? AND ' +
          'task_id > ? ORDER BY task_id LIMIT ?',
      ).all(this.name, after, options.pageSize + 1)
      : this.db.prepare(
        'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = ? AND ' +
          'task_status = ? AND task_id > ? ORDER BY task_id LIMIT ?',
      ).all(this.name, options.status, after, options.pageSize + 1);
    return catalogTaskPage(rows, options, scope);
  }

  /** @internal */
  getTask(taskId: string): CatalogTask | undefined {
    validateTaskId(taskId);
    const row = this.db.prepare(
      'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = ? AND ' +
        'task_id = ?',
    ).get(this.name, taskId);
    return row ? catalogTaskRow(row) : undefined;
  }

  /** @internal */
  getTaskQueueStats(sampledAt = Date.now()): CatalogTaskQueueStats {
    if (!Number.isSafeInteger(sampledAt) || sampledAt < 0) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid task queue stats');
    }
    const rows = this.db.prepare(
      'SELECT task_type, task_status, COUNT(*) AS task_count, ' +
        'SUM(CASE WHEN task_status = \'queued\' AND available_at_ms <= ? ' +
        'THEN 1 ELSE 0 END) AS ready_count, ' +
        'MIN(CASE WHEN task_status = \'queued\' AND available_at_ms <= ? ' +
        'THEN created_at_ms ELSE NULL END) AS oldest_ready_at_ms ' +
        'FROM iceberg_catalog_tasks WHERE catalog_name = ? ' +
        'GROUP BY task_type, task_status',
    ).all(sampledAt, sampledAt, this.name);
    return catalogTaskQueueStats(rows, this.name, sampledAt);
  }

  /** @internal */
  getLatestTaskByDedupeKey(dedupeKey: string): CatalogTask | undefined {
    if (typeof dedupeKey !== 'string' || !dedupeKey.trim()) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid task dedupe key');
    }
    const row = this.db.prepare(
      'SELECT * FROM iceberg_catalog_tasks WHERE catalog_name = ? AND ' +
        'dedupe_key = ? ORDER BY created_at_ms DESC, task_id DESC LIMIT 1',
    ).get(this.name, dedupeKey);
    return row ? catalogTaskRow(row) : undefined;
  }

  /** @internal */
  listMaintenanceChangesPage(
    options: CatalogMaintenanceChangePageOptions,
  ): CatalogMaintenanceChangePage {
    validateMaintenanceChangePageOptions(options);
    const rows = this.db.prepare(
      'SELECT change_id, change_type, table_namespace, table_name, ' +
        'scope_json FROM iceberg_catalog_maintenance_changes WHERE ' +
        'catalog_name = ? AND change_id > ? ORDER BY change_id LIMIT ?',
    ).all(this.name, options.afterChangeId, options.pageSize + 1);
    return maintenanceChangePage(rows, options.pageSize);
  }

  /** @internal */
  markMaintenanceChangesProcessed(changeIds: readonly number[]): void {
    const validated = changeIds.map(maintenanceChangeId);
    if (!validated.length) {
      return;
    }
    this.withTransaction(() => {
      const remove = this.db.prepare(
        'DELETE FROM iceberg_catalog_maintenance_changes WHERE ' +
          'catalog_name = ? AND change_id = ?',
      );
      for (const changeId of validated) {
        remove.run(this.name, changeId);
      }
    });
  }

  /** @internal */
  putMaintenancePolicy(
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
    return Promise.resolve(this.withTransaction(() => {
      this.db.prepare(
        'INSERT INTO iceberg_catalog_maintenance_policies (' +
          'policy_id, catalog_name, policy_type, scope_key, scope_json, ' +
          'policy_json, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?) ' +
          'ON CONFLICT (catalog_name, policy_type, scope_key) DO UPDATE SET ' +
          'scope_json = excluded.scope_json, ' +
          'policy_json = excluded.policy_json, ' +
          'updated_at_ms = excluded.updated_at_ms',
      ).run(
        newMaintenancePolicyId(),
        this.name,
        type,
        scopeKey,
        scopeJson,
        JSON.stringify(content),
        updatedAt,
      );
      const row = this.db.prepare(
        'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
          'catalog_name = ? AND policy_type = ? AND scope_key = ?',
      ).get(this.name, type, scopeKey);
      if (!row) {
        throw catalogError(
          'INVALID_OPERATION', 'Maintenance policy was not stored',
        );
      }
      return policyRow(row);
    }));
  }

  /** @internal */
  getMaintenancePolicy(
    rawType: CatalogMaintenancePolicyType,
    rawScope: CatalogMaintenancePolicyScope,
  ): CatalogMaintenancePolicy | undefined {
    const type = normalizeMaintenancePolicyType(rawType);
    const scope = normalizeMaintenancePolicyScope(rawScope);
    const row = this.db.prepare(
      'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = ? AND policy_type = ? AND scope_key = ?',
    ).get(this.name, type, maintenancePolicyScopeHash(scope));
    return row ? policyRow(row) : undefined;
  }

  /** @internal */
  deleteMaintenancePolicy(
    rawType: CatalogMaintenancePolicyType,
    rawScope: CatalogMaintenancePolicyScope,
  ): boolean {
    const type = normalizeMaintenancePolicyType(rawType);
    const scope = normalizeMaintenancePolicyScope(rawScope);
    return this.db.prepare(
      'DELETE FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = ? AND policy_type = ? AND scope_key = ?',
    ).run(this.name, type, maintenancePolicyScopeHash(scope)).changes === 1;
  }

  /** @internal */
  listMaintenancePoliciesPage(
    options: CatalogMaintenancePolicyPageOptions,
  ): CatalogMaintenancePolicyPage {
    const { after, scope } = validateMaintenancePolicyPageOptions(
      options, this.name,
    );
    const rows = this.db.prepare(
      'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = ? AND policy_id > ? ORDER BY policy_id LIMIT ?',
    ).all(this.name, after, options.pageSize + 1);
    return maintenancePolicyPage(rows, options, scope);
  }

  getApplicableMaintenancePolicies(
    requestedScope: CatalogMaintenancePolicyScope,
  ): readonly CatalogApplicableMaintenancePolicy[] {
    const scope = normalizeMaintenancePolicyScope(requestedScope);
    const scopeKeys = applicableMaintenancePolicyScopeHashes(scope);
    const rows = this.db.prepare(
      'SELECT * FROM iceberg_catalog_maintenance_policies WHERE ' +
        'catalog_name = ? AND scope_key IN (' +
        scopeKeys.map(() => '?').join(', ') + ')',
    ).all(this.name, ...scopeKeys);
    return resolveApplicablePolicies(rows.map(policyRow), scope);
  }

  /** @internal */
  claimTask(
    workerId: string,
    leaseMs = defaultTaskLeaseMs,
    now = Date.now(),
    requestedTaskTypes?: readonly string[],
  ): CatalogTask | undefined {
    validateTaskClaim(workerId, leaseMs, now);
    const taskTypes = validateTaskTypes(requestedTaskTypes);
    if (taskTypes && taskTypes.length === 0) {
      return;
    }
    return this.withTransaction(() => {
      this.db.prepare(
        'UPDATE iceberg_catalog_tasks SET task_status = \'failed\', ' +
          'error_message = ?, updated_at_ms = ?, worker_id = NULL, ' +
          'lease_expires_at_ms = NULL, heartbeat_at_ms = NULL ' +
          'WHERE catalog_name = ? AND task_status = \'running\' AND ' +
          'lease_expires_at_ms <= ? AND attempts >= max_attempts',
      ).run(
        'Worker lease expired after maximum attempts',
        now,
        this.name,
        now,
      );
      const taskTypeClause = taskTypes
        ? 'AND task_type IN (' + taskTypes.map(() => '?').join(', ') + ') '
        : '';
      const candidate = this.db.prepare(
        'SELECT task_id FROM iceberg_catalog_tasks WHERE catalog_name = ? ' +
          taskTypeClause + 'AND attempts < max_attempts AND (' +
          '(task_status = \'queued\' AND available_at_ms <= ?) OR ' +
          '(task_status = \'running\' AND lease_expires_at_ms <= ?)) ' +
          'ORDER BY available_at_ms, created_at_ms, task_id LIMIT 1',
      ).get(this.name, ...(taskTypes ?? []), now, now);
      if (!candidate || typeof candidate.task_id !== 'string') {
        return;
      }
      const taskId = candidate.task_id;
      const claimed = this.db.prepare(
        'UPDATE iceberg_catalog_tasks SET task_status = \'running\', ' +
          'attempts = attempts + 1, worker_id = ?, lease_expires_at_ms = ?, ' +
          'heartbeat_at_ms = ?, updated_at_ms = ? WHERE catalog_name = ? ' +
          'AND task_id = ?',
      ).run(workerId, now + leaseMs, now, now, this.name, taskId);
      if (claimed.changes !== 1) {
        return;
      }
      const row = this.db.prepare(
        'SELECT * FROM iceberg_catalog_tasks WHERE task_id = ?',
      ).get(taskId);
      return row ? catalogTaskRow(row) : undefined;
    });
  }

  /** @internal */
  heartbeatTask(
    taskId: string,
    workerId: string,
    leaseMs = defaultTaskLeaseMs,
    now = Date.now(),
  ): boolean {
    validateTaskId(taskId);
    validateTaskClaim(workerId, leaseMs, now);
    return this.db.prepare(
      'UPDATE iceberg_catalog_tasks SET lease_expires_at_ms = ?, ' +
        'heartbeat_at_ms = ?, updated_at_ms = ? WHERE catalog_name = ? ' +
        'AND task_id = ? AND task_status = \'running\' AND worker_id = ?',
    ).run(now + leaseMs, now, now, this.name, taskId, workerId).changes === 1;
  }

  /** @internal */
  completeTask(
    taskId: string,
    workerId: string,
    result?: unknown,
    now = Date.now(),
  ): boolean {
    validateTaskId(taskId);
    validateTaskClaim(workerId, defaultTaskLeaseMs, now);
    const resultJson = serializeTaskResult(result);
    return this.db.prepare(
      'UPDATE iceberg_catalog_tasks SET task_status = \'succeeded\', ' +
        'result_json = ?, error_message = NULL, worker_id = NULL, ' +
        'lease_expires_at_ms = NULL, heartbeat_at_ms = NULL, ' +
        'updated_at_ms = ? WHERE catalog_name = ? AND task_id = ? AND ' +
        'task_status = \'running\' AND worker_id = ?',
    ).run(resultJson, now, this.name, taskId, workerId).changes === 1;
  }

  /** @internal */
  completeTaskAndEnqueueTask(
    taskId: string,
    workerId: string,
    result: unknown,
    nextTaskInput: EnqueueCatalogTask,
    now = Date.now(),
  ): boolean {
    validateTaskId(taskId);
    validateTaskClaim(workerId, defaultTaskLeaseMs, now);
    const resultJson = serializeTaskResult(result);
    const nextTask = validateEnqueuedTask(nextTaskInput, now);
    return this.withTransaction(() => {
      const completed = this.db.prepare(
        'UPDATE iceberg_catalog_tasks SET task_status = \'succeeded\', ' +
          'result_json = ?, error_message = NULL, worker_id = NULL, ' +
          'lease_expires_at_ms = NULL, heartbeat_at_ms = NULL, ' +
          'updated_at_ms = ? WHERE catalog_name = ? AND task_id = ? AND ' +
          'task_status = \'running\' AND worker_id = ?',
      ).run(resultJson, now, this.name, taskId, workerId);
      if (completed.changes !== 1) {
        return false;
      }
      if (
        nextTask.dedupeKey !== null &&
        this.db.prepare(
          'SELECT 1 FROM iceberg_catalog_tasks WHERE catalog_name = ? AND ' +
            'dedupe_key = ? AND task_status IN (\'queued\', \'running\')',
        ).get(this.name, nextTask.dedupeKey)
      ) {
        return true;
      }
      this.db.prepare(
        'INSERT INTO iceberg_catalog_tasks (' +
          'task_id, catalog_name, task_type, task_status, payload_json, ' +
          'attempts, max_attempts, available_at_ms, created_at_ms, ' +
          'updated_at_ms, dedupe_key) ' +
          'VALUES (?, ?, ?, \'queued\', ?, 0, ?, ?, ?, ?, ?)',
      ).run(
        nextTask.id,
        this.name,
        nextTask.type,
        nextTask.payload,
        nextTask.maxAttempts,
        nextTask.availableAt,
        nextTask.createdAt,
        nextTask.createdAt,
        nextTask.dedupeKey,
      );
      return true;
    });
  }

  /** @internal */
  failTask(
    taskId: string,
    workerId: string,
    error: unknown,
    now = Date.now(),
  ): boolean {
    validateTaskId(taskId);
    validateTaskClaim(workerId, defaultTaskLeaseMs, now);
    const message = taskErrorMessage(error);
    return this.withTransaction(() => {
      const row = this.db.prepare(
        'SELECT attempts, max_attempts FROM iceberg_catalog_tasks ' +
          'WHERE catalog_name = ? AND task_id = ? AND ' +
          'task_status = \'running\' AND worker_id = ?',
      ).get(this.name, taskId, workerId);
      if (!row) {
        return false;
      }
      const attempts = Number(row.attempts);
      const maxAttempts = Number(row.max_attempts);
      const retry = attempts < maxAttempts;
      const status = retry ? 'queued' : 'failed';
      const availableAt = retry ? now + retryDelayMs(attempts) : now;
      return this.db.prepare(
        'UPDATE iceberg_catalog_tasks SET task_status = ?, ' +
          'error_message = ?, available_at_ms = ?, worker_id = NULL, ' +
          'lease_expires_at_ms = NULL, heartbeat_at_ms = NULL, ' +
          'updated_at_ms = ? WHERE catalog_name = ? AND task_id = ? AND ' +
          'task_status = \'running\' AND worker_id = ?',
      ).run(
        status,
        message,
        availableAt,
        now,
        this.name,
        taskId,
        workerId,
      ).changes === 1;
    });
  }

  /** @internal */
  cancelTask(taskId: string, now = Date.now()): boolean {
    validateTaskId(taskId);
    if (!Number.isSafeInteger(now) || now < 0) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid task cancellation');
    }
    return this.db.prepare(
      'UPDATE iceberg_catalog_tasks SET task_status = \'cancelled\', ' +
        'updated_at_ms = ?, worker_id = NULL, lease_expires_at_ms = NULL, ' +
        'heartbeat_at_ms = NULL WHERE catalog_name = ? AND task_id = ? AND ' +
        'task_status = \'queued\'',
    ).run(now, this.name, taskId).changes === 1;
  }

  /** @internal */
  listCatalogChangeEventsPage(
    options: CatalogChangeEventPageOptions,
  ): CatalogChangeEventPage {
    validateCatalogChangeEventPageOptions(options);
    const scope = catalogChangeEventScope(this.name);
    const after = decodeCatalogChangeEventCursor(options.pageToken, scope);
    const rows = this.db.prepare(
      'SELECT event_id, occurred_at_ms, event_type, table_namespace, ' +
        'table_name, previous_table_namespace, previous_table_name, ' +
        'metadata_location, previous_metadata_location, principal_id, ' +
        'request_id, request_method, request_path FROM ' +
        'iceberg_catalog_change_events WHERE catalog_name = ? AND ' +
        'event_id > ? ORDER BY event_id LIMIT ?',
    ).all(this.name, after ?? '0', options.pageSize + 1);
    options.signal?.throwIfAborted();
    return catalogChangeEventPage(rows, options.pageSize, scope);
  }
}
