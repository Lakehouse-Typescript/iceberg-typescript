export function tableLocationSelect(
  includeNamespaceLocation: boolean,
  catalogPlaceholder: '$1' | '?',
  source: 'tables' | 'candidate_keys' = 'tables',
): string {
  const namespaceLocationSelect = includeNamespaceLocation
    ? 'namespace_properties.property_value AS indexed_namespace_location, '
    : '';
  const namespaceLocationJoin = includeNamespaceLocation
    ? ' LEFT JOIN iceberg_namespace_properties AS namespace_properties ' +
      'ON namespace_properties.catalog_name = t.catalog_name AND ' +
      'namespace_properties.namespace = t.table_namespace AND ' +
      "namespace_properties.property_key = 'location'"
    : '';
  const tableJoin = source === 'candidate_keys'
    ? 'FROM candidate_keys AS candidates JOIN iceberg_tables AS t ON ' +
      't.catalog_name = candidates.catalog_name AND ' +
      't.table_namespace = candidates.table_namespace AND ' +
      't.table_name = candidates.table_name LEFT JOIN ' +
      'iceberg_catalog_table_locations AS locations ON ' +
      'locations.catalog_name = t.catalog_name AND ' +
      'locations.table_namespace = t.table_namespace AND ' +
      'locations.table_name = t.table_name'
    : 'FROM iceberg_tables AS t LEFT JOIN ' +
      'iceberg_catalog_table_locations AS locations ON ' +
      'locations.catalog_name = t.catalog_name AND ' +
      'locations.table_namespace = t.table_namespace AND ' +
      'locations.table_name = t.table_name';
  return 'SELECT t.table_namespace, t.table_name, t.metadata_location, ' +
    namespaceLocationSelect +
    'locations.metadata_location AS indexed_metadata_location, ' +
    'locations.table_location AS indexed_table_location ' +
    tableJoin + namespaceLocationJoin +
    ' WHERE t.catalog_name = ' + catalogPlaceholder;
}
