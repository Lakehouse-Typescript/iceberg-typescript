import type { DatabaseSync } from 'node:sqlite';
import type { CatalogObjectKey } from '../database.js';

/** Track incomplete indexes without scanning every table on each write. */
export function initializeSQLiteLocationTracking(
  db: DatabaseSync,
  typedRecords: boolean,
): void {
  const installed = db
    .prepare("SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = ?")
    .get('iceberg_catalog_location_index_deleted');
  if (!installed) {
    const columns = db
      .prepare('PRAGMA table_info(iceberg_catalog_table_locations)')
      .all();
    if (!columns.some((column) => column.name === 'prefix_complete')) {
      db.exec(
        'ALTER TABLE iceberg_catalog_table_locations ADD COLUMN ' +
          'prefix_complete INTEGER NOT NULL DEFAULT 0',
      );
    }
    db.exec(
      'UPDATE iceberg_catalog_table_locations AS locations ' +
        'SET prefix_complete = 1 ' +
        'WHERE table_location IS NOT NULL AND EXISTS (SELECT 1 FROM ' +
        'iceberg_catalog_table_location_prefixes AS prefixes WHERE ' +
        'prefixes.catalog_name = locations.catalog_name AND ' +
        'prefixes.table_namespace = locations.table_namespace AND ' +
        'prefixes.table_name = locations.table_name AND ' +
        'prefixes.is_table_root = 1) AND EXISTS (SELECT 1 FROM ' +
        'iceberg_catalog_table_metadata_prefixes AS prefixes ' +
        'WHERE prefixes.catalog_name = locations.catalog_name AND ' +
        'prefixes.table_namespace = locations.table_namespace AND ' +
        'prefixes.table_name = locations.table_name AND ' +
        'prefixes.is_metadata_root = 1);',
    );
    const typeFilter = typedRecords
      ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
      : '';
    db.exec(
      'INSERT OR IGNORE INTO iceberg_catalog_table_location_dirty ' +
        '(catalog_name, table_namespace, table_name) SELECT t.catalog_name, ' +
        't.table_namespace, t.table_name FROM iceberg_tables AS t LEFT JOIN ' +
        'iceberg_catalog_table_locations AS locations ON ' +
        'locations.catalog_name = t.catalog_name AND ' +
        'locations.table_namespace = t.table_namespace AND ' +
        'locations.table_name = t.table_name WHERE ' +
        '(t.metadata_location IS NULL OR ' +
        'locations.metadata_location IS NOT t.metadata_location OR ' +
        'locations.table_location IS NULL)' +
        typeFilter +
        ';',
    );
  }
  db.exec(
    'CREATE INDEX IF NOT EXISTS iceberg_catalog_incomplete_locations ON ' +
      'iceberg_catalog_table_locations (prefix_complete) ' +
      'WHERE prefix_complete = 0;',
  );
  createIndexTriggers(db);
}

function createIndexTriggers(db: DatabaseSync): void {
  const markDirty = (row: 'OLD' | 'NEW') =>
    'INSERT INTO iceberg_catalog_table_location_dirty ' +
    '(catalog_name, table_namespace, table_name) SELECT t.catalog_name, ' +
    't.table_namespace, t.table_name FROM iceberg_tables AS t WHERE ' +
    `t.catalog_name = ${row}.catalog_name AND ` +
    `t.table_namespace = ${row}.table_namespace AND ` +
    `t.table_name = ${row}.table_name AND NOT EXISTS (SELECT 1 FROM ` +
    'iceberg_catalog_table_location_dirty AS dirty WHERE ' +
    'dirty.catalog_name = t.catalog_name AND ' +
    'dirty.table_namespace = t.table_namespace AND ' +
    'dirty.table_name = t.table_name);';
  const incomplete = (row: 'OLD' | 'NEW') =>
    'UPDATE iceberg_catalog_table_locations SET prefix_complete = 0 WHERE ' +
    `catalog_name = ${row}.catalog_name AND ` +
    `table_namespace = ${row}.table_namespace AND ` +
    `table_name = ${row}.table_name ` +
    'AND prefix_complete <> 0;';
  db.exec(
    'CREATE TRIGGER IF NOT EXISTS iceberg_catalog_location_index_deleted ' +
      'AFTER DELETE ON iceberg_catalog_table_locations BEGIN ' +
      markDirty('OLD') +
      ' END;' +
      'CREATE TRIGGER IF NOT EXISTS iceberg_catalog_location_index_inserted ' +
      'AFTER INSERT ON iceberg_catalog_table_locations BEGIN ' +
      incomplete('NEW') +
      markDirty('NEW') +
      ' END;' +
      'CREATE TRIGGER IF NOT EXISTS iceberg_catalog_location_index_changed ' +
      'AFTER UPDATE OF catalog_name, table_namespace, table_name, ' +
      'metadata_location, table_location ON iceberg_catalog_table_locations ' +
      'BEGIN ' +
      incomplete('NEW') +
      markDirty('OLD') +
      markDirty('NEW') +
      ' END;',
  );
  for (const table of [
    'iceberg_catalog_table_location_prefixes',
    'iceberg_catalog_table_metadata_prefixes',
  ]) {
    for (const [event, affected] of [
      ['INSERT', incomplete('NEW')],
      ['DELETE', incomplete('OLD')],
      ['UPDATE', incomplete('OLD') + incomplete('NEW')],
    ]) {
      db.exec(
        `CREATE TRIGGER IF NOT EXISTS ${table}_${event}_incomplete ` +
          `AFTER ${event} ON ${table} BEGIN ${affected} END;`,
      );
    }
  }
}

export function hasIncompleteSQLiteLocationIndex(
  db: DatabaseSync,
  key: CatalogObjectKey,
): boolean {
  return (
    db
      .prepare(
        'SELECT 1 FROM iceberg_catalog_table_locations ' +
          'WHERE prefix_complete = 0 AND NOT (catalog_name = ? AND ' +
          'table_namespace = ? AND table_name = ?) LIMIT 1',
      )
      .get(...key) !== undefined
  );
}

export function isSQLiteLocationIndexComplete(
  db: DatabaseSync,
  key: CatalogObjectKey,
): boolean {
  return db.prepare(
    'SELECT prefix_complete FROM iceberg_catalog_table_locations WHERE ' +
      'catalog_name = ? AND table_namespace = ? AND table_name = ?',
  ).get(...key)?.prefix_complete === 1;
}

export function markSQLiteLocationIndexComplete(
  db: DatabaseSync,
  key: CatalogObjectKey,
): void {
  db.prepare(
    'UPDATE iceberg_catalog_table_locations SET prefix_complete = 1 WHERE ' +
      'catalog_name = ? AND table_namespace = ? AND table_name = ?',
  ).run(...key);
}
