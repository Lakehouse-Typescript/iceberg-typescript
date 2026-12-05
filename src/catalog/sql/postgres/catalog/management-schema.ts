import { randomUUID } from 'node:crypto';
import { string } from '../../../../metadata/schema/values.js';
import {
  catalogIdentifierVarcharLength,
  catalogMetadataLocationVarcharLength,
} from '../../constants.js';
import { deletedTabularTimestamp } from '../../catalog/deleted-tabulars.js';
import { defaultTaskAttempts, serializeTaskJson } from '../../tasks/index.js';
import { functionRelation } from '../../catalog/function.js';
import { transaction } from '../database.js';
import type { PostgreSQLPool } from '../database.js';

export async function initializeTaskQueue(pool: PostgreSQLPool): Promise<void> {
  await transaction(pool, async (client) => {
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtext('Iceberg catalog tasks'), " +
        "hashtext(current_schema()))",
    );
    await client.query(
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
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_ready ' +
        'ON iceberg_catalog_tasks ' +
        '(catalog_name, task_status, available_at_ms, created_at_ms, task_id)',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_lease ' +
        'ON iceberg_catalog_tasks ' +
        '(catalog_name, task_status, lease_expires_at_ms)',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_page ' +
        'ON iceberg_catalog_tasks (catalog_name, task_id)',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_stats ' +
        'ON iceberg_catalog_tasks ' +
        '(catalog_name, task_type, task_status, available_at_ms, ' +
        'created_at_ms)',
    );
    await client.query(
      'CREATE UNIQUE INDEX IF NOT EXISTS iceberg_catalog_tasks_dedupe ' +
        'ON iceberg_catalog_tasks (catalog_name, dedupe_key) ' +
        "WHERE dedupe_key IS NOT NULL AND task_status IN ('queued', 'running')",
    );
    await client.query(
      'CREATE TABLE IF NOT EXISTS iceberg_catalog_maintenance_policies (' +
        'policy_id VARCHAR(36) NOT NULL PRIMARY KEY, ' +
        `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        'policy_type VARCHAR(64) NOT NULL, scope_key VARCHAR(64) NOT NULL, ' +
        'scope_json TEXT NOT NULL, policy_json TEXT NOT NULL, ' +
        'updated_at_ms BIGINT NOT NULL, ' +
        'UNIQUE (catalog_name, policy_type, scope_key))',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_maintenance_policies_page ' +
        'ON iceberg_catalog_maintenance_policies (catalog_name, policy_id)',
    );
    const { rows } = await client.query(
      'SELECT deleted.deleted_id, deleted.catalog_name, ' +
        'deleted.deleted_at_ms, deleted.expires_at_ms ' +
        'FROM iceberg_catalog_deleted_tabulars AS deleted WHERE NOT EXISTS (' +
        'SELECT 1 FROM iceberg_catalog_tasks AS task WHERE ' +
        'task.catalog_name = deleted.catalog_name AND task.dedupe_key = ' +
        '\'deleted-tabular-purge:\' || deleted.deleted_id)',
    );
    for (const row of rows) {
      const deletedId = string(row.deleted_id, 'deleted object ID');
      const catalogName = string(row.catalog_name, 'catalog name');
      const deletedAt = deletedTabularTimestamp(
        row.deleted_at_ms, 'deletion time',
      );
      const expiresAt = deletedTabularTimestamp(
        row.expires_at_ms, 'expiration time',
      );
      if (expiresAt <= deletedAt) {
        continue;
      }
      await client.query(
        'INSERT INTO iceberg_catalog_tasks (' +
          'task_id, catalog_name, task_type, task_status, payload_json, ' +
          'attempts, max_attempts, available_at_ms, created_at_ms, ' +
          'updated_at_ms, dedupe_key) ' +
          'VALUES ($1, $2, \'deleted-tabular.purge-expired\', \'queued\', ' +
          '$3, 0, $4, $5, $6, $6, $7) ON CONFLICT DO NOTHING',
        [
          randomUUID(),
          catalogName,
          serializeTaskJson({ limit: 100 }, 'catalog task payload'),
          defaultTaskAttempts,
          expiresAt,
          deletedAt,
          'deleted-tabular-purge:' + deletedId,
        ],
      );
    }
  });
}

export async function initializeDeletedTabulars(
  pool: PostgreSQLPool,
): Promise<void> {
  await transaction(pool, async (client) => {
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtext('Iceberg deleted tabulars'), " +
        "hashtext(current_schema()))",
    );
    await client.query(
      'CREATE TABLE IF NOT EXISTS iceberg_catalog_deleted_tabulars (' +
        'deleted_id VARCHAR(36) NOT NULL PRIMARY KEY, ' +
        (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
          'NOT NULL, table_namespace ' +
          `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
          `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
          'NOT NULL, ') +
        'namespace_json TEXT NOT NULL, object_type VARCHAR(5) NOT NULL, ' +
        (`metadata_location ` +
          `VARCHAR(${catalogMetadataLocationVarcharLength}) NOT NULL, ` +
          `table_location VARCHAR(${catalogMetadataLocationVarcharLength}), ` +
          'previous_metadata_location ' +
          `VARCHAR(${catalogMetadataLocationVarcharLength}), `) +
        'deleted_at_ms BIGINT NOT NULL, expires_at_ms BIGINT NOT NULL, ' +
        'purge_started BOOLEAN NOT NULL DEFAULT FALSE, ' +
        'purge_started_at_ms BIGINT, ' +
        'UNIQUE (catalog_name, table_namespace, table_name))',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_deleted_tabulars_expiry ' +
        'ON iceberg_catalog_deleted_tabulars ' +
        '(catalog_name, expires_at_ms, deleted_id)',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_deleted_tabulars_page ' +
        'ON iceberg_catalog_deleted_tabulars (catalog_name, deleted_id)',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS ' +
        'iceberg_catalog_deleted_tabulars_missing_location_lookup ON ' +
        'iceberg_catalog_deleted_tabulars ' +
        '(catalog_name, table_namespace, table_name) ' +
        'WHERE table_location IS NULL',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS ' +
        'iceberg_catalog_deleted_tabulars_root_child ' +
        'ON iceberg_catalog_deleted_tabulars (catalog_name, ' +
        "(split_part(table_namespace, '.', 1)))",
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS ' +
        'iceberg_catalog_deleted_tabulars_namespace_prefix ' +
        'ON iceberg_catalog_deleted_tabulars ' +
        '(catalog_name, table_namespace varchar_pattern_ops)',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS ' +
        'iceberg_catalog_deleted_tabulars_hierarchy ' +
        'ON iceberg_catalog_deleted_tabulars (catalog_name, ' +
        "(split_part(table_namespace, '.', 1)), " +
        "(split_part(table_namespace, '.', 2)), " +
        "(split_part(table_namespace, '.', 3)), " +
        "(split_part(table_namespace, '.', 4)), " +
        "(split_part(table_namespace, '.', 5)))",
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS ' +
        'iceberg_deleted_tabulars_metadata_location_hash ' +
        'ON iceberg_catalog_deleted_tabulars USING HASH (metadata_location)',
    );
    await client.query(
      'ALTER TABLE iceberg_catalog_deleted_tabulars ADD COLUMN IF NOT EXISTS ' +
        'previous_metadata_location VARCHAR(' +
        catalogMetadataLocationVarcharLength + ')',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS ' +
        'iceberg_deleted_tabulars_previous_metadata_location_hash ' +
        'ON iceberg_catalog_deleted_tabulars ' +
        'USING HASH (previous_metadata_location)',
    );
    await client.query(
      'ALTER TABLE iceberg_catalog_deleted_tabulars ADD COLUMN IF NOT EXISTS ' +
        'purge_started_at_ms BIGINT',
    );
    await client.query(
      'ALTER TABLE iceberg_catalog_deleted_tabulars ADD COLUMN IF NOT EXISTS ' +
        'table_location VARCHAR(' +
        catalogMetadataLocationVarcharLength + ')',
    );
  });
}


export async function initializeFunctionNamespaceIndex(
  pool: PostgreSQLPool,
): Promise<void> {
  if (!(await pool.query('SELECT to_regclass($1) IS NOT NULL AS ready', [
    functionRelation,
  ])).rows[0]?.ready) {
    return;
  }
  await transaction(pool, async (client) => {
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtext('Iceberg function catalog'), " +
        'hashtext(current_schema()))',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_functions_root_child ' +
        `ON ${functionRelation} (catalog_name, ` +
        "(split_part(table_namespace, '.', 1)))",
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_functions_namespace_prefix ' +
        `ON ${functionRelation} ` +
        '(catalog_name, table_namespace varchar_pattern_ops)',
    );
    await client.query(
      'CREATE INDEX IF NOT EXISTS iceberg_functions_namespace_hierarchy ' +
        'ON ' + functionRelation + ' (catalog_name, ' +
        "(split_part(table_namespace, '.', 1)), " +
        "(split_part(table_namespace, '.', 2)), " +
        "(split_part(table_namespace, '.', 3)), " +
        "(split_part(table_namespace, '.', 4)), " +
        "(split_part(table_namespace, '.', 5)))",
    );
  });
}
