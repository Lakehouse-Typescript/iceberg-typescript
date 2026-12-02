import type { DatabaseSync } from 'node:sqlite';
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
import {
  createSQLiteCatalogChangeEventTable,
  createSQLiteCatalogChangeEventTriggers,
} from './catalog-change-events-schema.js';

export function initializeSQLiteCatalogSchema(
  db: DatabaseSync,
  name: string,
  hasRecordType: () => boolean,
): void {
  createCatalogTables(db);
  createSQLiteCatalogChangeEventTable(db);
  createTableLocationReservations(db);
  upgradeDeletedTabulars(db);
  enqueueMissingDeletedTabularTasks(db);
  const typedRecords = hasRecordType();
  if (typedRecords) {
    db.exec(
      'CREATE INDEX IF NOT EXISTS iceberg_tables_catalog_views ' +
        'ON iceberg_tables (catalog_name, table_namespace, table_name) ' +
        "WHERE iceberg_type = 'VIEW'",
    );
  }
  initializeMaintenanceChangeTracking(db, typedRecords);
  createLocationTrackingTriggers(db, typedRecords);
  createSQLiteCatalogChangeEventTriggers(db, typedRecords);
  upgradeLocationPrefixIndex(db, name, typedRecords);
}

function enqueueMissingDeletedTabularTasks(db: DatabaseSync): void {
  const rows = db.prepare(
    'SELECT deleted.deleted_id, deleted.catalog_name, ' +
      'deleted.deleted_at_ms, deleted.expires_at_ms ' +
      'FROM iceberg_catalog_deleted_tabulars AS deleted WHERE NOT EXISTS (' +
      'SELECT 1 FROM iceberg_catalog_tasks AS task WHERE ' +
      'task.catalog_name = deleted.catalog_name AND task.dedupe_key = ' +
      '\'deleted-tabular-purge:\' || deleted.deleted_id)',
  ).all();
  const insert = db.prepare(
    'INSERT INTO iceberg_catalog_tasks (' +
      'task_id, catalog_name, task_type, task_status, payload_json, ' +
      'attempts, max_attempts, available_at_ms, created_at_ms, ' +
      'updated_at_ms, dedupe_key) ' +
      'VALUES (?, ?, \'deleted-tabular.purge-expired\', \'queued\', ?, ' +
      '0, ?, ?, ?, ?, ?)',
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
    const dedupeKey = 'deleted-tabular-purge:' + deletedId;
    insert.run(
      randomUUID(),
      catalogName,
      serializeTaskJson({ limit: 100 }, 'catalog task payload'),
      defaultTaskAttempts,
      expiresAt,
      deletedAt,
      deletedAt,
      dedupeKey,
    );
  }
}

function upgradeDeletedTabulars(db: DatabaseSync): void {
  const columns = new Set(
    db.prepare('PRAGMA table_info(iceberg_catalog_deleted_tabulars)')
      .all()
      .map((column) => column.name),
  );
  if (!columns.has('previous_metadata_location')) {
    db.exec(
      'ALTER TABLE iceberg_catalog_deleted_tabulars ADD COLUMN ' +
        `previous_metadata_location ` +
        `VARCHAR(${catalogMetadataLocationVarcharLength})`,
    );
  }
  if (!columns.has('purge_started_at_ms')) {
    db.exec(
      'ALTER TABLE iceberg_catalog_deleted_tabulars ADD COLUMN ' +
        'purge_started_at_ms BIGINT',
    );
  }
}

function initializeMaintenanceChangeTracking(
  db: DatabaseSync,
  typedRecords: boolean,
): void {
  db.exec(
    'CREATE TABLE IF NOT EXISTS iceberg_catalog_maintenance_changes (' +
      'change_id INTEGER PRIMARY KEY AUTOINCREMENT, ' +
      `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
      'change_type VARCHAR(16) NOT NULL, ' +
      `table_namespace VARCHAR(${catalogIdentifierVarcharLength}), ` +
      `table_name VARCHAR(${catalogIdentifierVarcharLength}), ` +
      'scope_json TEXT);' +
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_maintenance_changes_page ' +
      'ON iceberg_catalog_maintenance_changes (catalog_name, change_id);' +
      'CREATE UNIQUE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_changes_table ON ' +
      'iceberg_catalog_maintenance_changes ' +
      '(catalog_name, table_namespace, table_name) ' +
      "WHERE change_type = 'table';" +
      'CREATE UNIQUE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_changes_deleted ON ' +
      'iceberg_catalog_maintenance_changes ' +
      '(catalog_name, table_namespace, table_name) ' +
      "WHERE change_type = 'table-deleted';" +
      'CREATE UNIQUE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_changes_policy ON ' +
      'iceberg_catalog_maintenance_changes (catalog_name, scope_json) ' +
      "WHERE change_type = 'policy';",
  );
  const tableFilter = typedRecords
    ? " WHEN NEW.iceberg_type = 'TABLE' OR NEW.iceberg_type IS NULL"
    : '';
  const tableUpdateFilter = typedRecords
    ? " AND (NEW.iceberg_type = 'TABLE' OR NEW.iceberg_type IS NULL)"
    : '';
  const tableDeleteFilter = typedRecords
    ? " WHEN OLD.iceberg_type = 'TABLE' OR OLD.iceberg_type IS NULL"
    : '';
  const tableRenameFilter = typedRecords
    ? " AND (OLD.iceberg_type = 'TABLE' OR OLD.iceberg_type IS NULL)"
    : '';
  db.exec(
    'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_table_insert AFTER INSERT ON ' +
      'iceberg_tables' + tableFilter +
      ' BEGIN INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, table_namespace, table_name) ' +
      "VALUES (NEW.catalog_name, 'table', NEW.table_namespace, " +
      'NEW.table_name) ON CONFLICT (catalog_name, table_namespace, ' +
      "table_name) WHERE change_type = 'table' DO UPDATE SET " +
      'change_id = excluded.change_id; END;' +
      'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_table_rename AFTER UPDATE OF ' +
      'table_namespace, table_name ON iceberg_tables ' +
      'WHEN (OLD.table_namespace IS NOT NEW.table_namespace OR ' +
      'OLD.table_name IS NOT NEW.table_name)' + tableRenameFilter +
      ' BEGIN INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, table_namespace, table_name) ' +
      "VALUES (OLD.catalog_name, 'table-deleted', OLD.table_namespace, " +
      'OLD.table_name) ON CONFLICT (catalog_name, table_namespace, ' +
      "table_name) WHERE change_type = 'table-deleted' DO UPDATE SET " +
      'change_id = excluded.change_id; END;' +
      'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_table_delete AFTER DELETE ON ' +
      'iceberg_tables' + tableDeleteFilter +
      ' BEGIN INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, table_namespace, table_name) ' +
      "VALUES (OLD.catalog_name, 'table-deleted', OLD.table_namespace, " +
      'OLD.table_name) ON CONFLICT (catalog_name, table_namespace, ' +
      "table_name) WHERE change_type = 'table-deleted' DO UPDATE SET " +
      'change_id = excluded.change_id; END;' +
      'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_table_update AFTER UPDATE OF ' +
      'metadata_location, table_namespace, table_name ON iceberg_tables ' +
      'WHEN (NEW.metadata_location IS NOT OLD.metadata_location OR ' +
      'NEW.table_namespace IS NOT OLD.table_namespace OR ' +
      'NEW.table_name IS NOT OLD.table_name)' + tableUpdateFilter +
      ' BEGIN INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, table_namespace, table_name) ' +
      "VALUES (NEW.catalog_name, 'table', NEW.table_namespace, " +
      'NEW.table_name) ON CONFLICT (catalog_name, table_namespace, ' +
      "table_name) WHERE change_type = 'table' DO UPDATE SET " +
      'change_id = excluded.change_id; END;' +
      'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_policy_insert AFTER INSERT ON ' +
      'iceberg_catalog_maintenance_policies ' +
      'BEGIN INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, scope_json) ' +
      "VALUES (NEW.catalog_name, 'policy', NEW.scope_json) " +
      'ON CONFLICT (catalog_name, scope_json) ' +
      "WHERE change_type = 'policy' DO UPDATE SET " +
      'change_id = excluded.change_id; END;' +
      'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_policy_update AFTER UPDATE ON ' +
      'iceberg_catalog_maintenance_policies ' +
      'BEGIN INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, scope_json) ' +
      "VALUES (NEW.catalog_name, 'policy', NEW.scope_json) " +
      'ON CONFLICT (catalog_name, scope_json) ' +
      "WHERE change_type = 'policy' DO UPDATE SET " +
      'change_id = excluded.change_id; END;' +
      'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_maintenance_policy_delete AFTER DELETE ON ' +
      'iceberg_catalog_maintenance_policies ' +
      'BEGIN INSERT INTO iceberg_catalog_maintenance_changes (' +
      'catalog_name, change_type, scope_json) ' +
      "VALUES (OLD.catalog_name, 'policy', OLD.scope_json) " +
      'ON CONFLICT (catalog_name, scope_json) ' +
      "WHERE change_type = 'policy' DO UPDATE SET " +
      'change_id = excluded.change_id; END;',
  );
}

function createCatalogTables(db: DatabaseSync): void {
  db.exec(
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
      'PRIMARY KEY (catalog_name, table_namespace, table_name));' +
      'CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        `NOT NULL, namespace ` +
        `VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, ') +
      (`property_key VARCHAR(${catalogPropertyKeyVarcharLength}), ` +
        `property_value VARCHAR(${catalogPropertyValueVarcharLength}), ` +
        'PRIMARY KEY (catalog_name, namespace, property_key));') +
      'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_namespace_properties_location_lookup ON ' +
      'iceberg_namespace_properties ' +
      '(catalog_name, namespace, property_value) ' +
      "WHERE property_key = 'location';" +
      'CREATE TABLE IF NOT EXISTS iceberg_catalog_table_locations (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, ') +
      (`metadata_location ` +
        `VARCHAR(${catalogMetadataLocationVarcharLength}) NOT NULL, ` +
        'table_location TEXT, ') +
      'PRIMARY KEY (catalog_name, table_namespace, table_name));' +
      'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_location_prefixes (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, prefix_hash TEXT NOT NULL, ' +
        'is_table_root INTEGER NOT NULL, ') +
      'PRIMARY KEY (catalog_name, table_namespace, table_name, ' +
      'prefix_hash));' +
      'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_location_prefix_lookup ON ' +
      'iceberg_catalog_table_location_prefixes (' +
      'catalog_name, prefix_hash, is_table_root);' +
      'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_location_prefix_versions (' +
      `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
      'NOT NULL PRIMARY KEY, version INTEGER NOT NULL);' +
      'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_location_dirty (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, ') +
      'PRIMARY KEY (catalog_name, table_namespace, table_name));' +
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
      'purge_started INTEGER NOT NULL DEFAULT 0, ' +
      'purge_started_at_ms BIGINT, ' +
      'UNIQUE (catalog_name, table_namespace, table_name));' +
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_deleted_tabulars_expiry ' +
      'ON iceberg_catalog_deleted_tabulars ' +
      '(catalog_name, expires_at_ms, deleted_id);' +
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_deleted_tabulars_page ' +
      'ON iceberg_catalog_deleted_tabulars (catalog_name, deleted_id);',
  );
  createCatalogTaskTables(db);
}

function createCatalogTaskTables(db: DatabaseSync): void {
  db.exec(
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
      'dedupe_key VARCHAR(200));' +
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_ready ' +
      'ON iceberg_catalog_tasks ' +
      '(catalog_name, task_status, available_at_ms, created_at_ms, task_id);' +
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_lease ' +
      'ON iceberg_catalog_tasks ' +
      '(catalog_name, task_status, lease_expires_at_ms);' +
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_page ' +
      'ON iceberg_catalog_tasks (catalog_name, task_id);' +
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_tasks_stats ' +
      'ON iceberg_catalog_tasks ' +
      '(catalog_name, task_type, task_status, available_at_ms, ' +
      'created_at_ms);' +
      'CREATE UNIQUE INDEX IF NOT EXISTS iceberg_catalog_tasks_dedupe ' +
      'ON iceberg_catalog_tasks (catalog_name, dedupe_key) ' +
      'WHERE dedupe_key IS NOT NULL AND ' +
      "task_status IN ('queued', 'running');" +
      'CREATE TABLE IF NOT EXISTS iceberg_catalog_maintenance_policies (' +
      'policy_id VARCHAR(36) NOT NULL PRIMARY KEY, ' +
      `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
      'policy_type VARCHAR(64) NOT NULL, scope_key VARCHAR(64) NOT NULL, ' +
      'scope_json TEXT NOT NULL, policy_json TEXT NOT NULL, ' +
      'updated_at_ms BIGINT NOT NULL, ' +
      'UNIQUE (catalog_name, policy_type, scope_key));' +
      'CREATE INDEX IF NOT EXISTS iceberg_catalog_maintenance_policies_page ' +
      'ON iceberg_catalog_maintenance_policies (catalog_name, policy_id);',
  );
}

function createTableLocationReservations(db: DatabaseSync): void {
  db.exec(
    'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_location_reservations (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, `) +
      'table_location TEXT NOT NULL, metadata_json TEXT NOT NULL, ' +
      'expires_at_ms BIGINT NOT NULL, ' +
      'PRIMARY KEY (catalog_name, table_namespace, table_name));' +
      'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_location_reservations_expiry ON ' +
      'iceberg_catalog_table_location_reservations (expires_at_ms)',
  );
}

function createLocationTrackingTriggers(
  db: DatabaseSync,
  typedRecords: boolean,
): void {
  // Recreate the delete trigger so catalogs upgraded from earlier versions
  // keep a table's location reserved until its caller releases it.
  db.exec('DROP TRIGGER IF EXISTS iceberg_catalog_table_location_dirty_delete');
  const newTableFilter = typedRecords
    ? " WHEN NEW.iceberg_type = 'TABLE' OR NEW.iceberg_type IS NULL"
    : '';
  const oldTableFilter = typedRecords
    ? " WHEN OLD.iceberg_type = 'TABLE' OR OLD.iceberg_type IS NULL"
    : '';
  db.exec(
    'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_table_location_dirty_insert AFTER INSERT ON ' +
      'iceberg_tables' +
      newTableFilter +
      ' BEGIN INSERT OR IGNORE INTO ' +
      'iceberg_catalog_table_location_dirty (catalog_name, ' +
      'table_namespace, table_name) VALUES (NEW.catalog_name, ' +
      'NEW.table_namespace, NEW.table_name); END;' +
      'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_table_location_dirty_update AFTER UPDATE OF ' +
      'metadata_location, table_namespace, table_name ON ' +
      'iceberg_tables' +
      newTableFilter +
      ' BEGIN DELETE FROM ' +
      'iceberg_catalog_table_location_dirty WHERE ' +
      'catalog_name = OLD.catalog_name AND ' +
      'table_namespace = OLD.table_namespace AND table_name = ' +
      'OLD.table_name; INSERT OR IGNORE INTO ' +
      'iceberg_catalog_table_location_dirty (catalog_name, ' +
      'table_namespace, table_name) VALUES (NEW.catalog_name, ' +
      'NEW.table_namespace, NEW.table_name); END;' +
      'CREATE TRIGGER IF NOT EXISTS ' +
      'iceberg_catalog_table_location_dirty_delete AFTER DELETE ON ' +
      'iceberg_tables' +
      oldTableFilter +
      ' BEGIN DELETE FROM ' +
      'iceberg_catalog_table_location_dirty WHERE ' +
      'catalog_name = OLD.catalog_name AND ' +
      'table_namespace = OLD.table_namespace AND table_name = ' +
      'OLD.table_name; END;',
  );
}

function upgradeLocationPrefixIndex(
  db: DatabaseSync,
  name: string,
  typedRecords: boolean,
): void {
  const version = db
    .prepare(
      'SELECT version FROM ' +
        'iceberg_catalog_table_location_prefix_versions ' +
        'WHERE catalog_name = ?',
    )
    .get(name)?.version;
  const currentVersion = typeof version === 'number' ||
      typeof version === 'bigint'
    ? Number(version)
    : 0;
  if (currentVersion >= 4) {
    return;
  }
  if (currentVersion < 3) {
    markMissingTableLocations(db, name, typedRecords);
  }
  db.prepare(
    'DELETE FROM iceberg_catalog_table_location_prefixes ' +
      'WHERE catalog_name = ?',
  ).run(name);
  backfillExistingLocationPrefixes(db, name);
  db.prepare(
    'INSERT INTO iceberg_catalog_table_location_prefix_versions ' +
      '(catalog_name, version) VALUES (?, 4) ON CONFLICT ' +
      '(catalog_name) DO UPDATE SET version = excluded.version',
  ).run(name);
}

function backfillExistingLocationPrefixes(
  db: DatabaseSync,
  name: string,
): void {
  const rows = db
    .prepare(
      'SELECT table_namespace, table_name, table_location FROM ' +
        'iceberg_catalog_table_locations WHERE catalog_name = ? ' +
        'AND table_location IS NOT NULL',
    )
    .all(name);
  const insert = db.prepare(
    'INSERT INTO iceberg_catalog_table_location_prefixes (' +
      'catalog_name, table_namespace, table_name, prefix_hash, ' +
      'is_table_root) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING',
  );
  for (const row of rows) {
    const tableNamespace = string(row.table_namespace, 'table namespace');
    const tableName = string(row.table_name, 'table name');
    const tableLocation = string(row.table_location, 'table location');
    const prefixes = tableLocationPrefixHashes(tableLocation);
    for (const prefix of prefixes ?? []) {
      insert.run(
        name,
        tableNamespace,
        tableName,
        prefix.hash,
        prefix.isRoot ? 1 : 0,
      );
    }
  }
}

function markMissingTableLocations(
  db: DatabaseSync,
  name: string,
  typedRecords: boolean,
): void {
  const typeFilter = typedRecords
    ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
    : '';
  const missing = db
    .prepare(
      'SELECT t.table_namespace, t.table_name FROM iceberg_tables AS t ' +
        'LEFT JOIN iceberg_catalog_table_locations AS locations ON ' +
        'locations.catalog_name = t.catalog_name AND ' +
        'locations.table_namespace = t.table_namespace AND ' +
        'locations.table_name = t.table_name ' +
        'WHERE t.catalog_name = ? AND (locations.table_location IS NULL ' +
        'OR locations.metadata_location IS NOT t.metadata_location)' +
        typeFilter,
    )
    .all(name);
  const markDirty = db.prepare(
    'INSERT INTO iceberg_catalog_table_location_dirty (' +
      'catalog_name, table_namespace, table_name) VALUES (?, ?, ?) ' +
      'ON CONFLICT DO NOTHING',
  );
  for (const row of missing) {
    markDirty.run(
      name,
      string(row.table_namespace, 'table namespace'),
      string(row.table_name, 'table name'),
    );
  }
}
