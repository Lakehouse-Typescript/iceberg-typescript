import {
  catalogIcebergTypeVarcharLength,
  catalogIdentifierVarcharLength,
  catalogMetadataLocationVarcharLength,
  catalogPropertyKeyVarcharLength,
  catalogPropertyValueVarcharLength,
} from '../constants.js';

export const catalogBaseSchemaStatements: readonly string[] = [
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
  'CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (' +
    (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
      'NOT NULL, namespace ' +
      `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, `) +
    (`property_key VARCHAR(${catalogPropertyKeyVarcharLength}), ` +
      `property_value VARCHAR(${catalogPropertyValueVarcharLength}), ` +
      'PRIMARY KEY (catalog_name, namespace, property_key))'),
];
