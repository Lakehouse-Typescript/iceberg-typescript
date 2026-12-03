import type { DatabaseSync } from 'node:sqlite';
import { string } from '../../../../metadata/schema/values.js';
import { tableLocationPrefixHashes } from '../../locations/location.js';

export function createSQLiteTableLocationTrackingTriggers(
  db: DatabaseSync,
  typedRecords: boolean,
): void {
  // Recreate the delete trigger so upgraded catalogs keep removed table
  // locations reserved until their caller releases them.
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

export function upgradeSQLiteLocationPrefixIndex(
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
  if (currentVersion >= 6) {
    return;
  }
  if (currentVersion < 3) {
    markMissingTableLocations(db, name, typedRecords);
  }
  if (currentVersion < 5) {
    db.prepare(
      'DELETE FROM iceberg_catalog_table_location_prefixes ' +
        'WHERE catalog_name = ?',
    ).run(name);
    backfillExistingLocationPrefixes(db, name);
  }
  db.prepare(
    'DELETE FROM iceberg_catalog_table_metadata_prefixes ' +
      'WHERE catalog_name = ?',
  ).run(name);
  backfillExistingMetadataLocationPrefixes(db, name);
  db.prepare(
    'INSERT INTO iceberg_catalog_table_location_prefix_versions ' +
      '(catalog_name, version) VALUES (?, 6) ON CONFLICT ' +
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

function backfillExistingMetadataLocationPrefixes(
  db: DatabaseSync,
  name: string,
): void {
  const rows = db
    .prepare(
      'SELECT table_namespace, table_name, metadata_location FROM ' +
        'iceberg_catalog_table_locations WHERE catalog_name = ? ' +
        'AND metadata_location IS NOT NULL',
    )
    .all(name);
  const insert = db.prepare(
    'INSERT INTO iceberg_catalog_table_metadata_prefixes (' +
      'catalog_name, table_namespace, table_name, prefix_hash, ' +
      'is_metadata_root) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING',
  );
  for (const row of rows) {
    const tableNamespace = string(row.table_namespace, 'table namespace');
    const tableName = string(row.table_name, 'table name');
    const metadataLocation = string(row.metadata_location, 'metadata location');
    const prefixes = tableLocationPrefixHashes(metadataLocation);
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
