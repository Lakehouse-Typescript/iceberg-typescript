import {
  catalogMetadataLocationVarcharLength,
} from '../../constants.js';
import { deletedTabularSchemaStatements } from
  '../../catalog/deleted-tabulars-schema.js';
import {
  deletedTabularPurgeTaskFromRow,
  pendingDeletedTabularPurgeTasksQuery,
} from '../../tasks/deleted-tabular-purge.js';
import { catalogTaskSchemaStatements } from '../../tasks/schema.js';
import { functionRelation } from '../../catalog/function.js';
import { transaction } from '../database.js';
import type { PostgreSQLPool } from '../database.js';

export async function initializeTaskQueue(pool: PostgreSQLPool): Promise<void> {
  await transaction(pool, async (client) => {
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtext('Iceberg catalog tasks'), " +
        "hashtext(current_schema()))",
    );
    for (const statement of catalogTaskSchemaStatements) {
      await client.query(statement);
    }
    const { rows } = await client.query(
      pendingDeletedTabularPurgeTasksQuery,
    );
    for (const row of rows) {
      const task = deletedTabularPurgeTaskFromRow(row);
      if (!task) {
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
          task.taskId,
          task.catalogName,
          task.payloadJson,
          task.maxAttempts,
          task.availableAt,
          task.createdAt,
          task.dedupeKey,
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
    for (const statement of deletedTabularSchemaStatements('postgres')) {
      await client.query(statement);
    }
    await client.query(
      'ALTER TABLE iceberg_catalog_deleted_tabulars ' +
        'ADD COLUMN IF NOT EXISTS approved_storage_location TEXT, ' +
        'ADD COLUMN IF NOT EXISTS approved_storage_uuid TEXT',
    );
    await client.query(
      'DO $iceberg$ DECLARE unique_name_constraint text; BEGIN ' +
        'SELECT c.conname INTO unique_name_constraint ' +
        'FROM pg_constraint AS c WHERE c.conrelid = ' +
        "'iceberg_catalog_deleted_tabulars'::regclass AND c.contype = 'u' " +
        'AND (SELECT array_agg(a.attname ORDER BY key.ordinality) ' +
        'FROM unnest(c.conkey) WITH ORDINALITY AS key(attnum, ordinality) ' +
        'JOIN pg_attribute AS a ON a.attrelid = c.conrelid AND ' +
        'a.attnum = key.attnum) = ' +
        "ARRAY['catalog_name', 'table_namespace', 'table_name']::name[] " +
        'LIMIT 1; IF unique_name_constraint IS NOT NULL THEN ' +
        "EXECUTE format('ALTER TABLE iceberg_catalog_deleted_tabulars " +
        "DROP CONSTRAINT %I', unique_name_constraint); END IF; END " +
        '$iceberg$',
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
