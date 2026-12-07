import {
  catalogIdentifierVarcharLength,
  catalogMetadataLocationVarcharLength,
} from '../constants.js';

export function deletedTabularSchemaStatements(
  backend: 'postgres' | 'sqlite',
): readonly [string, string, string] {
  const purgeStartedColumn = backend === 'postgres'
    ? 'purge_started BOOLEAN NOT NULL DEFAULT FALSE, '
    : 'purge_started INTEGER NOT NULL DEFAULT 0, ';
  return [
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
      'approved_storage_location TEXT, approved_storage_uuid TEXT, ' +
      'deleted_at_ms BIGINT NOT NULL, expires_at_ms BIGINT NOT NULL, ' +
      purgeStartedColumn +
      'purge_started_at_ms BIGINT)',
    'CREATE INDEX IF NOT EXISTS iceberg_catalog_deleted_tabulars_expiry ' +
      'ON iceberg_catalog_deleted_tabulars ' +
      '(catalog_name, expires_at_ms, deleted_id)',
    'CREATE INDEX IF NOT EXISTS iceberg_catalog_deleted_tabulars_page ' +
      'ON iceberg_catalog_deleted_tabulars (catalog_name, deleted_id)',
  ];
}
