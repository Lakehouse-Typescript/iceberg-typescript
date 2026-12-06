export const tableLocationPrefixCandidateQueries =
  'SELECT indexed.catalog_name, indexed.table_namespace, ' +
  'indexed.table_name FROM unnest($2::text[]) AS lookup(prefix_hash) ' +
  'JOIN iceberg_catalog_table_location_prefixes AS indexed ON ' +
  'indexed.catalog_name = $1 AND indexed.is_table_root = TRUE AND ' +
  'indexed.prefix_hash = lookup.prefix_hash UNION SELECT ' +
  'indexed.catalog_name, indexed.table_namespace, indexed.table_name ' +
  'FROM unnest($3::text[]) AS lookup(prefix_hash) ' +
  'JOIN iceberg_catalog_table_location_prefixes AS indexed ON ' +
  'indexed.catalog_name = $1 AND ' +
  'indexed.prefix_hash = lookup.prefix_hash';
