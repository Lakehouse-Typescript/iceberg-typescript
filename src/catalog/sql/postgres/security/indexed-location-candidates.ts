import type { TableKey, PostgreSQLQueries } from '../database.js';
import type { TableLocationOverlapPrefixHashes }
  from '../../locations/location.js';

export async function indexedTableLocationCandidates(
  pool: PostgreSQLQueries,
  key: TableKey,
  prefixes: readonly TableLocationOverlapPrefixHashes[],
  now: number,
  typedRecords: boolean,
): Promise<Record<string, unknown>[]> {
  const all = [...new Set(prefixes.flatMap((prefix) => prefix.all))];
  const roots = [...new Set(prefixes.flatMap((prefix) => prefix.roots))];
  const typeFilter = typedRecords
    ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
    : '';
  const { rows } = await pool.query(
    'WITH unverified AS (' +
      'SELECT 1 FROM iceberg_catalog_table_location_dirty AS dirty ' +
      'JOIN iceberg_tables AS t ON t.catalog_name = dirty.catalog_name ' +
      'AND t.table_namespace = dirty.table_namespace AND ' +
      't.table_name = dirty.table_name WHERE NOT (' +
      'dirty.catalog_name = $3 AND dirty.table_namespace = $4 AND ' +
      'dirty.table_name = $5)' + typeFilter + ' LIMIT 1), ' +
      'candidate_keys AS (' +
      'SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
      'prefixes.table_name FROM unnest($1::text[]) ' +
      'AS lookup(prefix_hash) JOIN ' +
      'iceberg_catalog_table_location_prefixes AS prefixes ON ' +
      'prefixes.prefix_hash = lookup.prefix_hash AND ' +
      'prefixes.is_table_root = TRUE UNION ' +
      'SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
      'prefixes.table_name FROM unnest($2::text[]) ' +
      'AS lookup(prefix_hash) JOIN ' +
      'iceberg_catalog_table_location_prefixes AS prefixes ON ' +
      'prefixes.prefix_hash = lookup.prefix_hash UNION ' +
      'SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
      'prefixes.table_name FROM unnest($1::text[]) ' +
      'AS lookup(prefix_hash) JOIN ' +
      'iceberg_catalog_table_metadata_prefixes AS prefixes ON ' +
      'prefixes.prefix_hash = lookup.prefix_hash AND ' +
      'prefixes.is_metadata_root = TRUE UNION ' +
      'SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
      'prefixes.table_name FROM unnest($2::text[]) ' +
      'AS lookup(prefix_hash) JOIN ' +
      'iceberg_catalog_table_metadata_prefixes AS prefixes ON ' +
      'prefixes.prefix_hash = lookup.prefix_hash' +
      '), indexed_locations AS (' +
      'SELECT locations.catalog_name, locations.table_namespace, ' +
      'locations.table_name, locations.metadata_location, ' +
      'locations.table_location ' +
      'FROM candidate_keys AS candidates CROSS JOIN LATERAL (' +
      'SELECT locations.catalog_name, locations.table_namespace, ' +
      'locations.table_name, locations.metadata_location, ' +
      'locations.table_location FROM ' +
      'iceberg_catalog_table_locations AS locations WHERE ' +
      'locations.catalog_name = candidates.catalog_name AND ' +
      'locations.table_namespace = candidates.table_namespace AND ' +
      'locations.table_name = candidates.table_name OFFSET 0' +
      ') AS locations WHERE NOT (' +
      'locations.catalog_name = $3 AND ' +
      'locations.table_namespace = $4 AND locations.table_name = $5)' +
      '), reserved_locations AS (' +
      'SELECT catalog_name, table_namespace, table_name, ' +
      'NULL::text AS metadata_location, table_location, ' +
      'TRUE AS is_reservation FROM ' +
      'iceberg_catalog_table_location_reservations WHERE ' +
      'expires_at_ms > $6 AND NOT (' +
      'catalog_name = $3 AND table_namespace = $4 AND table_name = $5)' +
      '), candidate_locations AS (' +
      'SELECT indexed_locations.*, FALSE AS is_reservation ' +
      'FROM indexed_locations UNION ALL SELECT * FROM reserved_locations' +
      '), status AS (' +
      'SELECT EXISTS (SELECT 1 FROM unverified) AS unverified' +
      ') SELECT status.unverified, candidate_locations.* FROM status ' +
      'LEFT JOIN candidate_locations ' +
      'ON NOT status.unverified',
    [all, roots, ...key, now],
  );
  return rows;
}
