import { catalogError } from '../../../errors.js';
import type { DeletedCatalogTabular } from '../../../types.js';
import {
  deletedTabularRow,
} from '../../catalog/deleted-tabulars.js';
import type {
  DeletedTabularPageOptions,
} from '../../catalog/deleted-tabulars.js';
import { tableLocationPrefixHashes } from '../../locations/location.js';
import type { PostgreSQLQueries } from '../database.js';

export async function listDeletedTabularsOverlappingLocations(
  pool: PostgreSQLQueries,
  catalogName: string,
  options: { locations: readonly string[]; signal?: AbortSignal },
): Promise<readonly DeletedCatalogTabular[] | undefined> {
  options.signal?.throwIfAborted();
  const prefixes = new Map<string, boolean>();
  for (const location of options.locations) {
    const locationPrefixes = tableLocationPrefixHashes(location);
    if (!locationPrefixes) {
      return;
    }
    for (const prefix of locationPrefixes) {
      prefixes.set(
        prefix.hash,
        (prefixes.get(prefix.hash) ?? false) || prefix.isRoot,
      );
    }
  }
  const rootHashes = [...prefixes]
    .filter(([, isRoot]) => isRoot)
    .map(([hash]) => hash);
  if (prefixes.size === 0 || rootHashes.length === 0) {
    return;
  }
  const query =
    'WITH candidate_keys AS (' +
    'SELECT indexed.catalog_name, indexed.table_namespace, ' +
    'indexed.table_name FROM unnest($2::text[]) AS lookup(prefix_hash) ' +
    'JOIN iceberg_catalog_table_location_prefixes AS indexed ON ' +
    'indexed.catalog_name = $1 AND indexed.is_table_root = TRUE AND ' +
    'indexed.prefix_hash = lookup.prefix_hash UNION SELECT ' +
    'indexed.catalog_name, indexed.table_namespace, indexed.table_name ' +
    'FROM unnest($3::text[]) AS lookup(prefix_hash) ' +
    'JOIN iceberg_catalog_table_location_prefixes AS indexed ON ' +
    'indexed.catalog_name = $1 AND ' +
    'indexed.prefix_hash = lookup.prefix_hash UNION SELECT ' +
    'deleted.catalog_name, ' +
    'deleted.table_namespace, deleted.table_name FROM ' +
    'iceberg_catalog_deleted_tabulars AS deleted WHERE ' +
    'deleted.catalog_name = $1 AND deleted.table_location IS NULL UNION ' +
    'SELECT deleted.catalog_name, deleted.table_namespace, ' +
    'deleted.table_name FROM iceberg_catalog_table_location_dirty AS dirty ' +
    'JOIN iceberg_catalog_deleted_tabulars AS deleted ON ' +
    'deleted.catalog_name = dirty.catalog_name AND ' +
    'deleted.table_namespace = dirty.table_namespace AND ' +
    'deleted.table_name = dirty.table_name ' +
    'WHERE deleted.catalog_name = $1) ' +
    'SELECT deleted.deleted_id, deleted.namespace_json, ' +
    'deleted.table_name, deleted.object_type, deleted.metadata_location, ' +
    'deleted.table_location, deleted.deleted_at_ms, ' +
    'deleted.expires_at_ms FROM candidate_keys AS candidates ' +
    'CROSS JOIN LATERAL (SELECT deleted.deleted_id, ' +
    'deleted.namespace_json, deleted.table_name, deleted.object_type, ' +
    'deleted.metadata_location, deleted.table_location, ' +
    'deleted.deleted_at_ms, deleted.expires_at_ms, deleted.catalog_name, ' +
    'deleted.table_namespace FROM iceberg_catalog_deleted_tabulars AS ' +
    'deleted WHERE deleted.catalog_name = candidates.catalog_name AND ' +
    'deleted.table_namespace = candidates.table_namespace AND ' +
    'deleted.table_name = candidates.table_name OFFSET 0) AS deleted ' +
    'WHERE deleted.catalog_name = $1 ORDER BY deleted.deleted_id ' +
    'LIMIT $4';
  const values = [catalogName, [...prefixes.keys()], rootHashes, 100_001];
  const result = pool.queryNamed
    ? await pool.queryNamed(
      'iceberg_deleted_tabulars_overlapping_locations_v1',
      query,
      values,
    )
    : await pool.query(query, values);
  options.signal?.throwIfAborted();
  return result.rows.map(deletedTabularRow);
}

export async function cancelScheduledPurge(
  client: PostgreSQLQueries,
  catalogName: string,
  deletedId: string,
  now: number,
): Promise<void> {
  await client.query(
    'UPDATE iceberg_catalog_tasks SET task_status = \'cancelled\', ' +
      'updated_at_ms = $1, worker_id = NULL, lease_expires_at_ms = NULL, ' +
      'heartbeat_at_ms = NULL WHERE catalog_name = $2 AND dedupe_key = $3 ' +
      'AND task_status = \'queued\'',
    [now, catalogName, 'deleted-tabular-purge:' + deletedId],
  );
}

export function validateDeletedTabularPageOptions(
  options: DeletedTabularPageOptions,
): void {
  if (
    typeof options.catalogName !== 'string' ||
    !options.catalogName.trim() || typeof options.pageToken !== 'string' ||
    !Number.isSafeInteger(options.pageSize) || options.pageSize < 1 ||
    options.pageSize > 1000
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid deleted tabular page request',
    );
  }
}
