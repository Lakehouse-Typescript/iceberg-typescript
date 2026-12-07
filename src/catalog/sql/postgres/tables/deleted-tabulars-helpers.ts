import type { DeletedCatalogTabular } from '../../../types.js';
import {
  deletedTabularRow,
} from '../../catalog/deleted-tabulars.js';
import { tableLocationPrefixHashes } from '../../locations/location.js';
import { tableLocationPrefixCandidateQueries } from
  '../locations/prefix-candidates.js';
import type { purgeMetadataReferences } from '../../maintenance/purge.js';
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
    tableLocationPrefixCandidateQueries + ' UNION SELECT ' +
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

function purgeAliasCandidate(
  column: 'metadata_location' | 'previous_metadata_location',
): string {
  // Cloud aliases preserve the literal object path. Local symlinks and hard
  // links can have unrelated names, so only restrict their location syntax.
  return `(
    ($2::boolean AND (
      lower(left(${column}, 5)) = 'file:' OR
      left(${column}, 1) IN ('/', chr(92)) OR
      substr(${column}, 2, 2) IN (':/', ':' || chr(92))
    )) OR EXISTS (
      SELECT 1 FROM unnest($1::text[]) AS candidate(path)
      WHERE strpos(${column}, candidate.path) > 0
    )
  )`;
}

export async function hasSharedPurgeMetadata(
  client: PostgreSQLQueries,
  references: ReturnType<typeof purgeMetadataReferences>,
  excludeDeletedId?: string,
): Promise<boolean> {
  const exactLocations = [
    ...new Set([
      ...references.locations,
      ...(references.remoteAliases ?? []),
    ]),
  ];
  const exact = await client.query(
    'SELECT 1 FROM iceberg_tables WHERE metadata_location = ANY($1) ' +
      'OR previous_metadata_location = ANY($1) UNION ALL ' +
      'SELECT 1 FROM iceberg_catalog_deleted_tabulars WHERE ' +
      'deleted_id IS DISTINCT FROM $2 AND ' +
      '(metadata_location = ANY($1) OR ' +
      'previous_metadata_location = ANY($1)) LIMIT 1',
    [exactLocations, excludeDeletedId ?? null],
  );
  if (exact.rows.length) {
    return true;
  }
  if (!references.checkLocal && references.remoteAliasesComplete === true) {
    return false;
  }
  if (!references.checkLocal && !references.remotePaths.length) {
    return false;
  }

  await client.query(
    'DECLARE iceberg_purge_pointers NO SCROLL CURSOR FOR ' +
      'SELECT metadata_location, previous_metadata_location ' +
      'FROM iceberg_tables WHERE ' + purgeAliasCandidate('metadata_location') +
      ' OR ' + purgeAliasCandidate('previous_metadata_location') +
      ' UNION ALL SELECT metadata_location, previous_metadata_location ' +
      'FROM iceberg_catalog_deleted_tabulars WHERE ' +
      '($3::text IS NULL OR deleted_id <> $3) AND (' +
      purgeAliasCandidate('metadata_location') + ' OR ' +
      purgeAliasCandidate('previous_metadata_location') + ')',
    [references.remotePaths, references.checkLocal, excludeDeletedId ?? null],
  );
  let batchSize = 128;
  for (;;) {
    const { rows } = await client.query(
      `FETCH FORWARD ${batchSize} FROM iceberg_purge_pointers`,
    );
    if (references.shares(rows)) {
      return true;
    }
    if (rows.length < batchSize) {
      return false;
    }
    batchSize = 2048;
  }
}
