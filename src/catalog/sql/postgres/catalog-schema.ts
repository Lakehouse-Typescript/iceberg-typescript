import { catalogError } from '../../errors.js';
import { randomUUID } from 'node:crypto';
import { string } from '../../../metadata/values.js';
import {
  catalogIcebergTypeVarcharLength,
  catalogIdentifierVarcharLength,
  catalogMetadataLocationVarcharLength,
  catalogPropertyKeyVarcharLength,
  catalogPropertyValueVarcharLength,
} from '../constants.js';
import { tableLocationPrefixHashes } from '../location.js';
import { deletedTabularTimestamp } from '../deleted-tabulars.js';
import { defaultTaskAttempts, serializeTaskJson } from '../tasks.js';
import type { WritableFileIO } from '../../../io/file-io.js';
import { functionRelation } from '../function.js';
import {
  initializePostgreSQLMaintenanceChangeTracking,
} from './maintenance-change-schema.js';
import {
  catalogsPresent,
  hasRecordType,
  initializePostgresCleanup,
  postgresCleanupExists,
  transaction,
} from './common.js';
import type { PostgreSQLPool, PostgreSQLQueries } from './common.js';
import { initializePostgreSQLCatalogChangeEvents } from
  './catalog-change-events-schema.js';

export interface PostgreSQLCatalogSchemaOptions {
  initialize?: boolean;
  remoteMetadataCleanup?: 'managed';
  fileIO?: WritableFileIO;
}

export interface PostgreSQLCatalogSchemaState {
  typedRecords: boolean;
  managesMetadataCleanup: boolean;
  automaticallyDrainsMetadataCleanup: boolean;
}

export async function initializePostgreSQLCatalogSchema(
  pool: PostgreSQLPool,
  name: string,
  options: PostgreSQLCatalogSchemaOptions,
): Promise<PostgreSQLCatalogSchemaState> {
  await initializeBaseTables(pool, options.initialize);
  await initializeDeletedTabulars(pool);
  await initializeFunctionNamespaceIndex(pool);
  await initializeTaskQueue(pool);
  await initializePostgreSQLMaintenanceChangeTracking(pool);
  await initializeLocationIndex(pool, name);
  await initializePostgreSQLCatalogChangeEvents(pool);
  const typedRecords = (await pool.query(hasRecordType)).rows.length !== 0;
  if (typedRecords && options.initialize !== false) {
    await transaction(pool, async (client) => {
      await client.query(
        'CREATE INDEX IF NOT EXISTS iceberg_tables_catalog_views ' +
          'ON iceberg_tables (catalog_name, table_namespace, table_name) ' +
          "WHERE iceberg_type = 'VIEW'",
      );
    });
  }
  const automaticallyDrainsMetadataCleanup =
    options.remoteMetadataCleanup !== 'managed' &&
    Boolean(options.fileIO && options.fileIO.listFiles &&
      options.fileIO.deleteFileIfUnchanged);
  const cleanupQueueRequired =
    options.remoteMetadataCleanup === 'managed' ||
    automaticallyDrainsMetadataCleanup;
  if (cleanupQueueRequired && !(await postgresCleanupExists(pool))) {
    if (options.initialize === false) {
      throw catalogError(
        'INVALID_OPERATION',
        'PostgreSQL metadata cleanup table is missing',
      );
    }
    await transaction(pool, initializePostgresCleanup);
  }
  return {
    typedRecords,
    managesMetadataCleanup: await postgresCleanupExists(pool),
    automaticallyDrainsMetadataCleanup,
  };
}

async function initializeTaskQueue(pool: PostgreSQLPool): Promise<void> {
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

async function initializeDeletedTabulars(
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
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_deleted_tabulars_root_child ' +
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
      'ALTER TABLE iceberg_catalog_deleted_tabulars ADD COLUMN IF NOT EXISTS ' +
        'previous_metadata_location VARCHAR(' +
        catalogMetadataLocationVarcharLength + ')',
    );
    await client.query(
      'ALTER TABLE iceberg_catalog_deleted_tabulars ADD COLUMN IF NOT EXISTS ' +
        'purge_started_at_ms BIGINT',
    );
  });
}

async function initializeBaseTables(
  pool: PostgreSQLPool,
  initialize: boolean | undefined,
): Promise<void> {
  const ready = (await pool.query(catalogsPresent)).rows[0]?.ready === true;
  if (!ready && initialize === false) {
    throw catalogError(
      'INVALID_OPERATION',
      'PostgreSQL JDBC catalog tables are missing',
    );
  }
  if (!ready) {
    await transaction(pool, async (client) => {
      await client.query(
        "SELECT pg_advisory_xact_lock(hashtext('Iceberg JDBC catalog " +
          "setup'), hashtext(current_schema()))",
      );
      await client.query(
        'CREATE TABLE IF NOT EXISTS iceberg_tables (' +
          (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
            'NOT NULL, table_namespace ' +
            `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
            `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
            'NOT NULL, ') +
          (`metadata_location ` +
            `VARCHAR(${catalogMetadataLocationVarcharLength}), ` +
            'previous_metadata_location ' +
            `VARCHAR(${catalogMetadataLocationVarcharLength}), ` +
            `iceberg_type VARCHAR(${catalogIcebergTypeVarcharLength}), `) +
          'PRIMARY KEY (catalog_name, table_namespace, table_name))',
      );
      await client.query(
        'CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (' +
          (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
            `NOT NULL, namespace ` +
            `VARCHAR(${catalogIdentifierVarcharLength}) ` +
            'NOT NULL, ') +
          (`property_key VARCHAR(${catalogPropertyKeyVarcharLength}), ` +
            `property_value VARCHAR(${catalogPropertyValueVarcharLength}), ` +
            'PRIMARY KEY (catalog_name, namespace, property_key))'),
      );
    });
  }
  if (initialize !== false) {
    await transaction(pool, async (client) => {
      await client.query(
        'CREATE INDEX IF NOT EXISTS iceberg_tables_root_child ' +
          'ON iceberg_tables (catalog_name, ' +
          "(split_part(table_namespace, '.', 1)))",
      );
      await client.query(
        'CREATE INDEX IF NOT EXISTS iceberg_namespace_properties_root_child ' +
          'ON iceberg_namespace_properties (catalog_name, ' +
          "(split_part(namespace, '.', 1))) WHERE property_key = 'exists'",
      );
      await client.query(
        'CREATE INDEX IF NOT EXISTS ' +
          'iceberg_namespace_properties_location_lookup ' +
          'ON iceberg_namespace_properties ' +
          '(catalog_name, namespace, property_value) ' +
          "WHERE property_key = 'location'",
      );
      await client.query(
        'CREATE INDEX IF NOT EXISTS ' +
          'iceberg_tables_namespace_prefix ' +
          'ON iceberg_tables (catalog_name, ' +
          'table_namespace varchar_pattern_ops)',
      );
      await client.query(
        'CREATE INDEX IF NOT EXISTS ' +
          'iceberg_namespace_properties_namespace_prefix ' +
          'ON iceberg_namespace_properties (catalog_name, ' +
          'namespace varchar_pattern_ops)',
      );
    });
  }
}

async function initializeFunctionNamespaceIndex(
  pool: PostgreSQLPool,
): Promise<void> {
  if (!(await pool.query('SELECT to_regclass($1) IS NOT NULL AS ready', [
    functionRelation,
  ])).rows[0]?.ready) {
    return;
  }
  await transaction(pool, async (client) => {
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
  });
}

async function initializeLocationIndex(
  pool: PostgreSQLPool,
  name: string,
): Promise<void> {
  await transaction(pool, async (client) => {
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtext('Iceberg catalog location " +
        "index'), hashtext(current_schema()))",
    );
    await createLocationIndexTables(client);
    const { rows } = await client.query(
      'SELECT version FROM ' +
        'iceberg_catalog_table_location_prefix_versions ' +
        'WHERE catalog_name = $1',
      [name],
    );
    const version = Number(rows[0]?.version ?? 0);
    if (version >= 4) {
      return;
    }
    if (version < 3) {
      await backfillLocationPrefixes(client, name);
      await markMissingLocationsDirty(client, name);
      await installLocationTracking(client);
    }
    await backfillMetadataLocationPrefixes(client, name);
    await setLocationIndexVersion(client, name);
  });
}

async function createLocationIndexTables(
  client: PostgreSQLQueries,
): Promise<void> {
  await client.query(
    'CREATE TABLE IF NOT EXISTS iceberg_catalog_table_locations (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, ') +
      (`metadata_location ` +
        `VARCHAR(${catalogMetadataLocationVarcharLength}) NOT NULL, ` +
        'table_location TEXT, ') +
      'PRIMARY KEY (catalog_name, table_namespace, table_name))',
  );
  await client.query(
    'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_location_reservations (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, `) +
      'table_location TEXT NOT NULL, metadata_json TEXT NOT NULL, ' +
      'expires_at_ms BIGINT NOT NULL, ' +
      'PRIMARY KEY (catalog_name, table_namespace, table_name))',
  );
  await client.query(
    'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_location_reservations_expiry ON ' +
      'iceberg_catalog_table_location_reservations (expires_at_ms)',
  );
  await client.query(
    'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_location_prefixes (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, prefix_hash TEXT NOT NULL, ' +
        'is_table_root BOOLEAN NOT NULL, ') +
      'PRIMARY KEY (catalog_name, table_namespace, table_name, ' +
      'prefix_hash))',
  );
  await client.query(
    'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_location_prefix_lookup ON ' +
      'iceberg_catalog_table_location_prefixes (' +
      'catalog_name, prefix_hash, is_table_root)',
  );
  await client.query(
    'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_location_global_prefix_lookup ON ' +
      'iceberg_catalog_table_location_prefixes (' +
      'prefix_hash, is_table_root, catalog_name)',
  );
  await client.query(
    'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_metadata_prefixes (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, prefix_hash TEXT NOT NULL, ' +
        'is_metadata_root BOOLEAN NOT NULL, ') +
      'PRIMARY KEY (catalog_name, table_namespace, table_name, ' +
      'prefix_hash))',
  );
  await client.query(
    'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_metadata_prefix_lookup ON ' +
      'iceberg_catalog_table_metadata_prefixes (' +
      'catalog_name, prefix_hash, is_metadata_root)',
  );
  await client.query(
    'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_metadata_global_prefix_lookup ON ' +
      'iceberg_catalog_table_metadata_prefixes (' +
      'prefix_hash, is_metadata_root, catalog_name)',
  );
  await client.query(
    'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_location_prefix_versions (' +
      `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
      'NOT NULL PRIMARY KEY, version INTEGER NOT NULL)',
  );
  await client.query(
    'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_location_dirty (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, ') +
      'PRIMARY KEY (catalog_name, table_namespace, table_name))',
  );
}

async function backfillLocationPrefixes(
  client: PostgreSQLQueries,
  name: string,
): Promise<void> {
  const { rows } = await client.query(
    'SELECT table_namespace, table_name, table_location FROM ' +
      'iceberg_catalog_table_locations WHERE catalog_name = $1 ' +
      'AND table_location IS NOT NULL',
    [name],
  );
  for (const row of rows) {
    if (typeof row.table_location !== 'string') {
      continue;
    }
    const prefixes = tableLocationPrefixHashes(row.table_location);
    for (const prefix of prefixes ?? []) {
      await client.query(
        'INSERT INTO iceberg_catalog_table_location_prefixes (' +
          'catalog_name, table_namespace, table_name, prefix_hash, ' +
          'is_table_root) VALUES ($1, $2, $3, $4, $5) ON CONFLICT ' +
          'DO NOTHING',
        [name, row.table_namespace, row.table_name, prefix.hash, prefix.isRoot],
      );
    }
  }
}

async function backfillMetadataLocationPrefixes(
  client: PostgreSQLQueries,
  name: string,
): Promise<void> {
  const { rows } = await client.query(
    'SELECT table_namespace, table_name, metadata_location FROM ' +
      'iceberg_catalog_table_locations WHERE catalog_name = $1',
    [name],
  );
  const entries: {
    namespace: string;
    table: string;
    hash: string;
    isRoot: boolean;
  }[] = [];
  for (const row of rows) {
    if (
      typeof row.table_namespace !== 'string' ||
      typeof row.table_name !== 'string' ||
      typeof row.metadata_location !== 'string'
    ) {
      continue;
    }
    for (const prefix of tableLocationPrefixHashes(row.metadata_location) ?? []) {
      entries.push({
        namespace: row.table_namespace,
        table: row.table_name,
        hash: prefix.hash,
        isRoot: prefix.isRoot,
      });
    }
  }
  const batchSize = 6000;
  for (let offset = 0; offset < entries.length; offset += batchSize) {
    const batch = entries.slice(offset, offset + batchSize);
    await client.query(
      'INSERT INTO iceberg_catalog_table_metadata_prefixes (' +
        'catalog_name, table_namespace, table_name, prefix_hash, ' +
        'is_metadata_root) SELECT $1, entry.table_namespace, ' +
        'entry.table_name, entry.prefix_hash, entry.is_metadata_root ' +
        'FROM unnest($2::text[], $3::text[], $4::text[], $5::boolean[]) ' +
        'AS entry(table_namespace, table_name, prefix_hash, ' +
        'is_metadata_root) ON CONFLICT DO NOTHING',
      [
        name,
        batch.map((entry) => entry.namespace),
        batch.map((entry) => entry.table),
        batch.map((entry) => entry.hash),
        batch.map((entry) => entry.isRoot),
      ],
    );
  }
}

async function markMissingLocationsDirty(
  client: PostgreSQLQueries,
  name: string,
): Promise<void> {
  const { rows } = await client.query(
    'SELECT t.table_namespace, t.table_name FROM iceberg_tables AS t ' +
      'LEFT JOIN iceberg_catalog_table_locations AS locations ON ' +
      'locations.catalog_name = t.catalog_name AND ' +
      'locations.table_namespace = t.table_namespace AND ' +
      'locations.table_name = t.table_name WHERE t.catalog_name = $1 ' +
      "AND coalesce(to_jsonb(t)->>'iceberg_type', 'TABLE') = 'TABLE' " +
      'AND (locations.table_location IS NULL OR ' +
      'locations.metadata_location IS DISTINCT FROM t.metadata_location)',
    [name],
  );
  for (const row of rows) {
    await client.query(
      'INSERT INTO iceberg_catalog_table_location_dirty (' +
        'catalog_name, table_namespace, table_name) ' +
        'VALUES ($1, $2, $3) ON CONFLICT DO NOTHING',
      [name, row.table_namespace, row.table_name],
    );
  }
}

async function installLocationTracking(
  client: PostgreSQLQueries,
): Promise<void> {
  await installLocationTrackingFunction(client);
  const { rows } = await client.query(
    'SELECT tgname FROM pg_trigger WHERE tgrelid = ' +
      '$1::regclass AND NOT tgisinternal AND tgname = ANY($2::text[])',
    [
      'iceberg_tables',
      [
        'iceberg_catalog_table_location_insert',
        'iceberg_catalog_table_location_update',
        'iceberg_catalog_table_location_delete',
      ],
    ],
  );
  const installed = new Set(rows.map((row) => row.tgname));
  for (const [name, action] of locationTriggers) {
    if (!installed.has(name)) {
      await client.query(action);
    }
  }
}

async function installLocationTrackingFunction(
  client: PostgreSQLQueries,
): Promise<void> {
  await client.query(
    'CREATE OR REPLACE FUNCTION ' +
      'iceberg_catalog_track_table_location() RETURNS trigger ' +
      'LANGUAGE plpgsql AS $iceberg_catalog$ BEGIN ' +
      "IF TG_OP = 'DELETE' THEN " +
      'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
      'catalog_name = OLD.catalog_name AND ' +
      'table_namespace = OLD.table_namespace AND ' +
      'table_name = OLD.table_name; RETURN OLD; END IF; ' +
      "IF TG_OP = 'UPDATE' THEN " +
      'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
      'catalog_name = OLD.catalog_name AND ' +
      'table_namespace = OLD.table_namespace AND ' +
      'table_name = OLD.table_name; END IF; ' +
      "IF coalesce(to_jsonb(NEW)->>'iceberg_type', 'TABLE') <> 'TABLE' " +
      'THEN RETURN NEW; END IF; ' +
      'INSERT INTO iceberg_catalog_table_location_dirty (' +
      'catalog_name, table_namespace, table_name) ' +
      'VALUES (NEW.catalog_name, NEW.table_namespace, NEW.table_name) ' +
      'ON CONFLICT DO NOTHING; RETURN NEW; END; ' +
      '$iceberg_catalog$',
  );
}

const locationTriggers: readonly (readonly [string, string])[] = [
  [
    'iceberg_catalog_table_location_insert',
    'CREATE TRIGGER iceberg_catalog_table_location_insert ' +
      'AFTER INSERT ON iceberg_tables FOR EACH ROW EXECUTE FUNCTION ' +
      'iceberg_catalog_track_table_location()',
  ],
  [
    'iceberg_catalog_table_location_update',
    'CREATE TRIGGER iceberg_catalog_table_location_update ' +
      'AFTER UPDATE ON iceberg_tables FOR EACH ROW EXECUTE FUNCTION ' +
      'iceberg_catalog_track_table_location()',
  ],
  [
    'iceberg_catalog_table_location_delete',
    'CREATE TRIGGER iceberg_catalog_table_location_delete ' +
      'AFTER DELETE ON iceberg_tables FOR EACH ROW EXECUTE FUNCTION ' +
      'iceberg_catalog_track_table_location()',
  ],
];

async function setLocationIndexVersion(
  client: PostgreSQLQueries,
  name: string,
): Promise<void> {
  await client.query(
    'INSERT INTO ' +
      'iceberg_catalog_table_location_prefix_versions ' +
      '(catalog_name, version) VALUES ($1, 4) ON CONFLICT ' +
      '(catalog_name) DO UPDATE SET version = EXCLUDED.version',
    [name],
  );
}
