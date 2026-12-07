import { catalogIdentifierVarcharLength } from '../constants.js';

export const catalogTaskSchemaStatements: readonly string[] = [
  'CREATE TABLE IF NOT EXISTS iceberg_catalog_tasks (' +
    'task_id VARCHAR(36) NOT NULL PRIMARY KEY, ' +
    `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
    'task_type VARCHAR(128) NOT NULL, ' +
    'task_status VARCHAR(12) NOT NULL, payload_json TEXT NOT NULL, ' +
    'result_json TEXT, error_message TEXT, ' +
    'attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL, ' +
    'available_at_ms BIGINT NOT NULL, created_at_ms BIGINT NOT NULL, ' +
    'updated_at_ms BIGINT NOT NULL, worker_id VARCHAR(200), ' +
    'lease_expires_at_ms BIGINT, heartbeat_at_ms BIGINT, ' +
    'dedupe_key VARCHAR(200))',
  'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_ready ' +
    'ON iceberg_catalog_tasks ' +
    '(catalog_name, task_status, available_at_ms, created_at_ms, task_id)',
  'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_lease ' +
    'ON iceberg_catalog_tasks ' +
    '(catalog_name, task_status, lease_expires_at_ms)',
  'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_page ' +
    'ON iceberg_catalog_tasks (catalog_name, task_id)',
  'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_stats ' +
    'ON iceberg_catalog_tasks ' +
    '(catalog_name, task_type, task_status, available_at_ms, created_at_ms)',
  'CREATE UNIQUE INDEX IF NOT EXISTS iceberg_catalog_tasks_dedupe ' +
    'ON iceberg_catalog_tasks (catalog_name, dedupe_key) ' +
    "WHERE dedupe_key IS NOT NULL AND task_status IN ('queued', 'running')",
  'CREATE TABLE IF NOT EXISTS iceberg_catalog_maintenance_policies (' +
    'policy_id VARCHAR(36) NOT NULL PRIMARY KEY, ' +
    `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
    'policy_type VARCHAR(64) NOT NULL, scope_key VARCHAR(64) NOT NULL, ' +
    'scope_json TEXT NOT NULL, policy_json TEXT NOT NULL, ' +
    'updated_at_ms BIGINT NOT NULL, ' +
    'UNIQUE (catalog_name, policy_type, scope_key))',
  'CREATE INDEX IF NOT EXISTS iceberg_catalog_maintenance_policies_page ' +
    'ON iceberg_catalog_maintenance_policies (catalog_name, policy_id)',
];
