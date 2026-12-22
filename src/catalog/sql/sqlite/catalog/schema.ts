import { createTableStorageApprovals } from
  '../../locations/approved-storage.js';
import type { DatabaseSync } from 'node:sqlite';
import {
  catalogIdentifierVarcharLength,
  catalogMetadataLocationVarcharLength,
} from '../../constants.js';
import { catalogBaseSchemaStatements } from '../../catalog/base-schema.js';
import { deletedTabularSchemaStatements } from
  '../../catalog/deleted-tabulars-schema.js';
import {
  deletedTabularPurgeTaskFromRow,
  pendingDeletedTabularPurgeTasksQuery,
} from '../../tasks/deleted-tabular-purge.js';
import { catalogTaskSchemaStatements } from '../../tasks/schema.js';
import {
  createSQLiteTableLocationTrackingTriggers,
  upgradeSQLiteLocationPrefixIndex,
} from './location-index.js';
import { initializeSQLiteLocationTracking } from './location-tracking.js';
import {
  createSQLiteCatalogChangeEventTable,
  createSQLiteCatalogChangeEventTriggers,
} from '../events/schema.js';

export function initializeSQLiteCatalogSchema(
  db: DatabaseSync,
  name: string,
  hasRecordType: () => boolean,
): void {
  createCatalogTables(db);
  db.exec(createTableStorageApprovals);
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
  createSQLiteTableLocationTrackingTriggers(db, typedRecords);
  createSQLiteCatalogChangeEventTriggers(db, typedRecords);
  upgradeSQLiteLocationPrefixIndex(db, name, typedRecords);
  initializeSQLiteLocationTracking(db, typedRecords);
}

function enqueueMissingDeletedTabularTasks(db: DatabaseSync): void {
  const rows = db.prepare(pendingDeletedTabularPurgeTasksQuery).all();
  const insert = db.prepare(
    'INSERT INTO iceberg_catalog_tasks (' +
      'task_id, catalog_name, task_type, task_status, payload_json, ' +
      'attempts, max_attempts, available_at_ms, created_at_ms, ' +
      'updated_at_ms, dedupe_key) ' +
      'VALUES (?, ?, \'deleted-tabular.purge-expired\', \'queued\', ?, ' +
      '0, ?, ?, ?, ?, ?)',
  );
  for (const row of rows) {
    const task = deletedTabularPurgeTaskFromRow(row);
    if (!task) {
      continue;
    }
    insert.run(
      task.taskId,
      task.catalogName,
      task.payloadJson,
      task.maxAttempts,
      task.availableAt,
      task.createdAt,
      task.createdAt,
      task.dedupeKey,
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
  if (!columns.has('table_location')) {
    db.exec(
      'ALTER TABLE iceberg_catalog_deleted_tabulars ADD COLUMN ' +
        `table_location VARCHAR(${catalogMetadataLocationVarcharLength})`,
    );
  }
  if (!columns.has('purge_started')) {
    db.exec(
      'ALTER TABLE iceberg_catalog_deleted_tabulars ADD COLUMN ' +
        'purge_started INTEGER NOT NULL DEFAULT 0',
    );
  }
  for (const name of ['approved_storage_location', 'approved_storage_uuid']) {
    if (!columns.has(name)) {
      db.exec('ALTER TABLE iceberg_catalog_deleted_tabulars ' +
        `ADD COLUMN ${name} TEXT`);
    }
  }
  rebuildDeletedTabularsWithoutNameUniqueIndex(db);
}

function rebuildDeletedTabularsWithoutNameUniqueIndex(
  db: DatabaseSync,
): void {
  const indexes = db.prepare(
    'PRAGMA index_list(iceberg_catalog_deleted_tabulars)',
  ).all();
  const reservedNameColumns = [
    'catalog_name',
    'table_namespace',
    'table_name',
  ];
  const reservedNameIndex = indexes.find((index) => {
    if (index.unique !== 1) {
      return false;
    }
    const indexName = String(index.name).replace(/"/gu, '""');
    const columns = db.prepare(`PRAGMA index_info("${indexName}")`)
      .all()
      .map((column) => column.name);
    return JSON.stringify(columns) === JSON.stringify(reservedNameColumns);
  });
  if (!reservedNameIndex) {
    return;
  }

  const columns = [
    'deleted_id',
    'catalog_name',
    'table_namespace',
    'table_name',
    'namespace_json',
    'object_type',
    'metadata_location',
    'table_location',
    'previous_metadata_location',
    'approved_storage_location',
    'approved_storage_uuid',
    'deleted_at_ms',
    'expires_at_ms',
    'purge_started',
    'purge_started_at_ms',
  ];
  const columnList = columns.join(', ');
  db.exec(
    'DROP INDEX IF EXISTS iceberg_catalog_deleted_tabulars_expiry;' +
      'DROP INDEX IF EXISTS iceberg_catalog_deleted_tabulars_page;' +
      'ALTER TABLE iceberg_catalog_deleted_tabulars ' +
      'RENAME TO iceberg_catalog_deleted_tabulars_legacy;',
  );
  for (const statement of deletedTabularSchemaStatements('sqlite')) {
    db.exec(statement);
  }
  db.exec(
    'INSERT INTO iceberg_catalog_deleted_tabulars (' + columnList +
      ') SELECT ' + columnList + ' FROM ' +
      'iceberg_catalog_deleted_tabulars_legacy;' +
      'DROP TABLE iceberg_catalog_deleted_tabulars_legacy;',
  );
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
    catalogBaseSchemaStatements.join(';') + ';' +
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
      'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_location_prefix_global_lookup ON ' +
      'iceberg_catalog_table_location_prefixes ' +
      '(prefix_hash, is_table_root);' +
      'CREATE TABLE IF NOT EXISTS ' +
      'iceberg_catalog_table_metadata_prefixes (' +
      (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, table_namespace ' +
        `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
        `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
        'NOT NULL, prefix_hash TEXT NOT NULL, ' +
        'is_metadata_root INTEGER NOT NULL, ') +
      'PRIMARY KEY (catalog_name, table_namespace, table_name, ' +
      'prefix_hash));' +
      'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_metadata_prefix_lookup ON ' +
      'iceberg_catalog_table_metadata_prefixes (' +
      'catalog_name, prefix_hash, is_metadata_root);' +
      'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_catalog_table_metadata_prefix_global_lookup ON ' +
      'iceberg_catalog_table_metadata_prefixes ' +
      '(prefix_hash, is_metadata_root);' +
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
      deletedTabularSchemaStatements('sqlite').join(';') + ';',
  );
  createCatalogTaskTables(db);
}

function createCatalogTaskTables(db: DatabaseSync): void {
  db.exec(catalogTaskSchemaStatements.join(';\n'));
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

