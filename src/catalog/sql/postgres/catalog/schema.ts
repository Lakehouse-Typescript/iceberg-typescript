import { catalogError } from '../../../errors.js';
import {
  catalogIcebergTypeVarcharLength,
  catalogIdentifierVarcharLength,
  catalogMetadataLocationVarcharLength,
  catalogPropertyKeyVarcharLength,
  catalogPropertyValueVarcharLength,
} from '../../constants.js';
import { tableLocationPrefixHashes } from '../../locations/location.js';
import type { WritableFileIO } from '../../../../io/files/file-io.js';
import {
  initializePostgreSQLMaintenanceChangeTracking,
} from '../maintenance/schema.js';
import {
  catalogsPresent,
  hasRecordType,
  initializePostgresCleanup,
  postgresCleanupExists,
  transaction,
} from '../database.js';
import type { PostgreSQLPool, PostgreSQLQueries } from '../database.js';
import { initializePostgreSQLCatalogChangeEvents } from
  '../events/schema.js';
import {
  initializeDeletedTabulars,
  initializeFunctionNamespaceIndex,
  initializeTaskQueue,
} from './management-schema.js';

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
        "SELECT pg_advisory_xact_lock(hashtext('Iceberg JDBC catalog " +
          "setup'), hashtext(current_schema()))",
      );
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
        "SELECT pg_advisory_xact_lock(hashtext('Iceberg JDBC catalog " +
          "setup'), hashtext(current_schema()))",
      );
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
    if (version >= 6) {
      return;
    }
    if (version < 3) {
      await markMissingLocationsDirty(client, name);
      await installLocationTracking(client);
    }
    await client.query(
      'DELETE FROM iceberg_catalog_table_location_prefixes ' +
        'WHERE catalog_name = $1',
      [name],
    );
    await client.query(
      'DELETE FROM iceberg_catalog_table_metadata_prefixes ' +
        'WHERE catalog_name = $1',
      [name],
    );
    await backfillLocationPrefixes(client, name);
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
    const prefixes = tableLocationPrefixHashes(row.metadata_location);
    for (const prefix of prefixes ?? []) {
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
      '(catalog_name, version) VALUES ($1, 6) ON CONFLICT ' +
      '(catalog_name) DO UPDATE SET version = EXCLUDED.version',
    [name],
  );
}
