export const indexedTableLocationSelect =
  'SELECT locations.catalog_name, locations.table_namespace, ' +
  'locations.table_name, locations.metadata_location, ' +
  'locations.table_location FROM candidate_keys AS candidates ' +
  'CROSS JOIN LATERAL (SELECT locations.catalog_name, ' +
  'locations.table_namespace, locations.table_name, ' +
  'locations.metadata_location, locations.table_location FROM ' +
  'iceberg_catalog_table_locations AS locations WHERE ' +
  'locations.catalog_name = candidates.catalog_name AND ' +
  'locations.table_namespace = candidates.table_namespace AND ' +
  'locations.table_name = candidates.table_name OFFSET 0) AS locations ' +
  'WHERE NOT (locations.catalog_name = $3 AND ' +
  'locations.table_namespace = $4 AND locations.table_name = $5)';
