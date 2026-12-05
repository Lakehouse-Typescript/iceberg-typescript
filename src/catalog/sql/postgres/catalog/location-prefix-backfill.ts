import { tableLocationPrefixHashes } from '../../locations/location.js';
import type { PostgreSQLQueries } from '../database.js';

export async function backfillLocationPrefixes(
  client: PostgreSQLQueries,
  name: string,
): Promise<void> {
  const { rows } = await client.query(
    'SELECT table_namespace, table_name, table_location FROM ' +
      'iceberg_catalog_table_locations WHERE catalog_name = $1 ' +
      'AND table_location IS NOT NULL',
    [name],
  );
  for (const row of rows) {
    if (typeof row.table_location !== 'string') {
      continue;
    }
    const prefixes = tableLocationPrefixHashes(row.table_location);
    for (const prefix of prefixes ?? []) {
      await client.query(
        'INSERT INTO iceberg_catalog_table_location_prefixes (' +
          'catalog_name, table_namespace, table_name, prefix_hash, ' +
          'is_table_root) VALUES ($1, $2, $3, $4, $5) ON CONFLICT ' +
          'DO NOTHING',
        [name, row.table_namespace, row.table_name, prefix.hash, prefix.isRoot],
      );
    }
  }
}

export async function backfillDeletedLocationPrefixes(
  client: PostgreSQLQueries,
  name: string,
): Promise<void> {
  const { rows } = await client.query(
    'SELECT table_namespace, table_name, table_location FROM ' +
      'iceberg_catalog_deleted_tabulars WHERE catalog_name = $1 ' +
      'AND table_location IS NOT NULL',
    [name],
  );
  const entries: {
    namespace: string;
    table: string;
    hash: string;
    isRoot: boolean;
  }[] = [];
  const dirty: { namespace: string; table: string }[] = [];
  for (const row of rows) {
    if (
      typeof row.table_namespace !== 'string' ||
      typeof row.table_name !== 'string' ||
      typeof row.table_location !== 'string'
    ) {
      continue;
    }
    const prefixes = tableLocationPrefixHashes(row.table_location);
    if (!prefixes) {
      dirty.push({ namespace: row.table_namespace, table: row.table_name });
      continue;
    }
    for (const prefix of prefixes) {
      entries.push({
        namespace: row.table_namespace,
        table: row.table_name,
        hash: prefix.hash,
        isRoot: prefix.isRoot,
      });
    }
  }
  const batchSize = 6_000;
  for (let offset = 0; offset < entries.length; offset += batchSize) {
    const batch = entries.slice(offset, offset + batchSize);
    await client.query(
      'INSERT INTO iceberg_catalog_table_location_prefixes (' +
        'catalog_name, table_namespace, table_name, prefix_hash, ' +
        'is_table_root) SELECT $1, entry.table_namespace, entry.table_name, ' +
        'entry.prefix_hash, entry.is_table_root FROM unnest($2::text[], ' +
        '$3::text[], $4::text[], $5::boolean[]) AS ' +
        'entry(table_namespace, table_name, prefix_hash, is_table_root) ' +
        'ON CONFLICT DO NOTHING',
      [
        name,
        batch.map((entry) => entry.namespace),
        batch.map((entry) => entry.table),
        batch.map((entry) => entry.hash),
        batch.map((entry) => entry.isRoot),
      ],
    );
  }
  if (dirty.length) {
    await client.query(
      'INSERT INTO iceberg_catalog_table_location_dirty (' +
        'catalog_name, table_namespace, table_name) SELECT $1, ' +
        'entries.table_namespace, entries.table_name FROM ' +
        'unnest($2::text[], $3::text[]) AS ' +
        'entries(table_namespace, table_name) ON CONFLICT DO NOTHING',
      [
        name,
        dirty.map((entry) => entry.namespace),
        dirty.map((entry) => entry.table),
      ],
    );
  }
}

export async function backfillMetadataLocationPrefixes(
  client: PostgreSQLQueries,
  name: string,
): Promise<void> {
  const { rows } = await client.query(
    'SELECT table_namespace, table_name, metadata_location FROM ' +
      'iceberg_catalog_table_locations WHERE catalog_name = $1',
    [name],
  );
  const entries: {
    namespace: string;
    table: string;
    hash: string;
    isRoot: boolean;
  }[] = [];
  for (const row of rows) {
    if (
      typeof row.table_namespace !== 'string' ||
      typeof row.table_name !== 'string' ||
      typeof row.metadata_location !== 'string'
    ) {
      continue;
    }
    const prefixes = tableLocationPrefixHashes(row.metadata_location);
    for (const prefix of prefixes ?? []) {
      entries.push({
        namespace: row.table_namespace,
        table: row.table_name,
        hash: prefix.hash,
        isRoot: prefix.isRoot,
      });
    }
  }
  const batchSize = 6000;
  for (let offset = 0; offset < entries.length; offset += batchSize) {
    const batch = entries.slice(offset, offset + batchSize);
    await client.query(
      'INSERT INTO iceberg_catalog_table_metadata_prefixes (' +
        'catalog_name, table_namespace, table_name, prefix_hash, ' +
        'is_metadata_root) SELECT $1, entry.table_namespace, ' +
        'entry.table_name, entry.prefix_hash, entry.is_metadata_root ' +
        'FROM unnest($2::text[], $3::text[], $4::text[], $5::boolean[]) ' +
        'AS entry(table_namespace, table_name, prefix_hash, ' +
        'is_metadata_root) ON CONFLICT DO NOTHING',
      [
        name,
        batch.map((entry) => entry.namespace),
        batch.map((entry) => entry.table),
        batch.map((entry) => entry.hash),
        batch.map((entry) => entry.isRoot),
      ],
    );
  }
}
