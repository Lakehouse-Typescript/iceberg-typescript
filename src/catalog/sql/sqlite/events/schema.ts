import type { DatabaseSync } from 'node:sqlite';
import {
  catalogIdentifierVarcharLength,
  catalogMetadataLocationVarcharLength,
} from '../../constants.js';

export function createSQLiteCatalogChangeEventTable(
  db: DatabaseSync,
): void {
  db.exec(
    'CREATE TABLE IF NOT EXISTS iceberg_catalog_change_events (' +
      'event_id INTEGER PRIMARY KEY AUTOINCREMENT, ' +
      `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
      'occurred_at_ms BIGINT NOT NULL, event_type VARCHAR(32) NOT NULL, ' +
      `table_namespace VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
      `table_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
      `previous_table_namespace VARCHAR(${catalogIdentifierVarcharLength}), ` +
      `previous_table_name VARCHAR(${catalogIdentifierVarcharLength}), ` +
      `metadata_location VARCHAR(${catalogMetadataLocationVarcharLength}), ` +
      'previous_metadata_location ' +
        `VARCHAR(${catalogMetadataLocationVarcharLength}), ` +
      'principal_id TEXT, request_id TEXT, request_method TEXT, ' +
      'request_path TEXT)' +
      ';CREATE INDEX IF NOT EXISTS iceberg_catalog_change_events_page ON ' +
      'iceberg_catalog_change_events (catalog_name, event_id)',
  );
  upgradeSQLiteCatalogChangeEventTable(db);
}

function upgradeSQLiteCatalogChangeEventTable(db: DatabaseSync): void {
  const columns = new Set(
    db.prepare('PRAGMA table_info(iceberg_catalog_change_events)')
      .all()
      .map((column) => column.name),
  );
  const attributionColumns: readonly [string, string][] = [
    ['principal_id', 'TEXT'],
    ['request_id', 'TEXT'],
    ['request_method', 'TEXT'],
    ['request_path', 'TEXT'],
  ];
  for (const [name, type] of attributionColumns) {
    if (!columns.has(name)) {
      db.exec(
        'ALTER TABLE iceberg_catalog_change_events ADD COLUMN ' +
          name + ' ' + type,
      );
    }
  }
}

export function createSQLiteCatalogChangeEventTriggers(
  db: DatabaseSync,
  typedRecords: boolean,
): void {
  db.exec(
    'DROP TRIGGER IF EXISTS iceberg_catalog_change_event_insert;' +
      'DROP TRIGGER IF EXISTS iceberg_catalog_change_event_update;' +
      'DROP TRIGGER IF EXISTS iceberg_catalog_change_event_delete',
  );
  const objectType = typedRecords
    ? "CASE WHEN NEW.iceberg_type = 'VIEW' THEN 'view' ELSE 'table' END"
    : "'table'";
  const oldObjectType = typedRecords
    ? "CASE WHEN OLD.iceberg_type = 'VIEW' THEN 'view' ELSE 'table' END"
    : "'table'";
  const currentTypeCondition = typedRecords
    ? "(NEW.iceberg_type = 'TABLE' OR NEW.iceberg_type = 'VIEW' OR " +
      'NEW.iceberg_type IS NULL)'
    : '1';
  const previousTypeCondition = typedRecords
    ? "(OLD.iceberg_type = 'TABLE' OR OLD.iceberg_type = 'VIEW' OR " +
      'OLD.iceberg_type IS NULL)'
    : '1';
  const timestamp =
    'CAST((julianday(\'now\') - 2440587.5) * 86400000 AS INTEGER)';
  db.exec(
    'CREATE TRIGGER IF NOT EXISTS iceberg_catalog_change_event_insert ' +
      'AFTER INSERT ON iceberg_tables WHEN ' + currentTypeCondition +
      ' BEGIN INSERT INTO iceberg_catalog_change_events (' +
      'catalog_name, occurred_at_ms, event_type, table_namespace, ' +
      'table_name, metadata_location' +
      ') VALUES (NEW.catalog_name, ' +
      timestamp + ', ' + objectType + " || '.created', " +
      'NEW.table_namespace, NEW.table_name, NEW.metadata_location); END;' +
      'CREATE TRIGGER IF NOT EXISTS iceberg_catalog_change_event_update ' +
      'AFTER UPDATE ON iceberg_tables' +
      ' WHEN (OLD.metadata_location IS NOT NEW.metadata_location OR ' +
      'OLD.table_namespace IS NOT NEW.table_namespace OR ' +
      'OLD.table_name IS NOT NEW.table_name) AND ' + currentTypeCondition +
      ' BEGIN INSERT INTO iceberg_catalog_change_events (' +
      'catalog_name, occurred_at_ms, event_type, table_namespace, ' +
      'table_name, previous_table_namespace, previous_table_name, ' +
      'metadata_location, previous_metadata_location' +
      ') VALUES (' +
      'NEW.catalog_name, ' + timestamp + ', ' + objectType + " || CASE " +
      'WHEN OLD.table_namespace IS NOT NEW.table_namespace OR ' +
      "OLD.table_name IS NOT NEW.table_name THEN '.renamed' " +
      "ELSE '.metadata-committed' END, NEW.table_namespace, " +
      'NEW.table_name, CASE WHEN OLD.table_namespace IS NOT ' +
      'NEW.table_namespace OR OLD.table_name IS NOT NEW.table_name THEN ' +
      'OLD.table_namespace END, CASE WHEN OLD.table_namespace IS NOT ' +
      'NEW.table_namespace OR OLD.table_name IS NOT NEW.table_name THEN ' +
      'OLD.table_name END, NEW.metadata_location, CASE WHEN ' +
      'OLD.metadata_location IS NOT NEW.metadata_location THEN ' +
      'OLD.metadata_location END); END;' +
      'CREATE TRIGGER IF NOT EXISTS iceberg_catalog_change_event_delete ' +
      'AFTER DELETE ON iceberg_tables WHEN ' + previousTypeCondition +
      ' BEGIN INSERT INTO iceberg_catalog_change_events (' +
      'catalog_name, occurred_at_ms, event_type, table_namespace, ' +
      'table_name, metadata_location' +
      ') VALUES (OLD.catalog_name, ' +
      timestamp + ', ' + oldObjectType + " || '.deleted', " +
      'OLD.table_namespace, OLD.table_name, OLD.metadata_location); END;',
  );
}

export function createSQLiteCatalogChangeEventAttributionTrigger(
  db: DatabaseSync,
): void {
  db.exec(
    'DROP TRIGGER IF EXISTS temp.iceberg_catalog_change_event_attribution;' +
      'CREATE TEMP TRIGGER iceberg_catalog_change_event_attribution ' +
      'AFTER INSERT ON main.iceberg_catalog_change_events ' +
      'BEGIN UPDATE iceberg_catalog_change_events SET principal_id = ' +
      'iceberg_catalog_change_principal_id(), request_id = ' +
      'iceberg_catalog_change_request_id(), request_method = ' +
      'iceberg_catalog_change_request_method(), request_path = ' +
      'iceberg_catalog_change_request_path() WHERE event_id = NEW.event_id; ' +
      'END',
  );
}
