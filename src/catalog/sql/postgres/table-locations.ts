import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import { string } from '../../../metadata/index.js';
import type {
  CatalogTableLocation,
  ListTableLocationsOptions,
  TableIdentifier,
} from '../../types.js';
import { tableLocationPrefixHashes } from '../location.js';
import { tableKey, transaction } from './common.js';
import { PostgreSQLCatalogCommitPointers } from './commit-pointers.js';

interface TableLocationRow {
  table_namespace: unknown;
  table_name: unknown;
  metadata_location: unknown;
  indexed_metadata_location: unknown;
  indexed_table_location: unknown;
}

interface TableLocationIndexEntry {
  identifier: TableIdentifier;
  metadataLocation: string;
  location: string;
}

interface TableLocationCleanupEntry {
  identifier: TableIdentifier;
  metadataLocation: string;
}

interface ResolvedTableLocation {
  result: CatalogTableLocation;
  toIndex?: TableLocationIndexEntry;
  toClean?: TableLocationCleanupEntry;
}

export class PostgreSQLCatalogTableLocations
  extends PostgreSQLCatalogCommitPointers
{
  async listTableLocations(
    options: ListTableLocationsOptions = {},
  ): Promise<readonly CatalogTableLocation[]> {
    options.signal?.throwIfAborted();
    const rows = await this.tableLocationRows(options);
    const resolved: CatalogTableLocation[] = [];
    const toIndex: TableLocationIndexEntry[] = [];
    const toClean: TableLocationCleanupEntry[] = [];
    for (const row of rows) {
      const item = await this.resolveTableLocation(row, options);
      resolved.push(item.result);
      if (item.toIndex) {
        toIndex.push(item.toIndex);
      }
      if (item.toClean) {
        toClean.push(item.toClean);
      }
    }
    await this.updateTableLocationIndex(toIndex, toClean, options);
    return resolved;
  }

  private async tableLocationRows(
    options: ListTableLocationsOptions,
  ): Promise<TableLocationRow[]> {
    const prefixes =
      options.overlappingLocation === undefined
        ? undefined
        : tableLocationPrefixHashes(options.overlappingLocation);
    const rootHash = prefixes?.find((prefix) => prefix.isRoot)?.hash;
    let query =
      'SELECT t.table_namespace, t.table_name, t.metadata_location, ' +
      'locations.metadata_location AS indexed_metadata_location, ' +
      'locations.table_location AS indexed_table_location ' +
      'FROM iceberg_tables AS t LEFT JOIN ' +
      'iceberg_catalog_table_locations AS locations ON ' +
      'locations.catalog_name = t.catalog_name AND ' +
      'locations.table_namespace = t.table_namespace AND ' +
      'locations.table_name = t.table_name WHERE t.catalog_name = $1';
    const parameters: unknown[] = [this.name];
    if (prefixes && rootHash) {
      query =
        'WITH candidate_keys AS (' +
        'SELECT catalog_name, table_namespace, table_name FROM ' +
        'iceberg_catalog_table_location_prefixes WHERE catalog_name = $1 ' +
        'AND ((is_table_root = TRUE AND prefix_hash = ANY($2::text[])) ' +
        'OR prefix_hash = $3) UNION SELECT catalog_name, table_namespace, ' +
        'table_name FROM iceberg_catalog_table_location_dirty ' +
        'WHERE catalog_name = $1) ' +
        'SELECT t.table_namespace, t.table_name, t.metadata_location, ' +
        'locations.metadata_location AS indexed_metadata_location, ' +
        'locations.table_location AS indexed_table_location ' +
        'FROM candidate_keys AS candidates JOIN iceberg_tables AS t ON ' +
        't.catalog_name = candidates.catalog_name AND ' +
        't.table_namespace = candidates.table_namespace AND ' +
        't.table_name = candidates.table_name LEFT JOIN ' +
        'iceberg_catalog_table_locations AS locations ON ' +
        'locations.catalog_name = t.catalog_name AND ' +
        'locations.table_namespace = t.table_namespace AND ' +
        'locations.table_name = t.table_name WHERE t.catalog_name = $1';
      parameters.push(
        prefixes.map((prefix) => prefix.hash),
        rootHash,
      );
    }
    const typeFilter = this.typedRecords
      ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
      : " AND coalesce(to_jsonb(t)->>'iceberg_type', 'TABLE') = 'TABLE'";
    const { rows } = await this.pool.query(query + typeFilter, parameters);
    return rows as unknown as TableLocationRow[];
  }

  private async resolveTableLocation(
    row: TableLocationRow,
    options: ListTableLocationsOptions,
  ): Promise<ResolvedTableLocation> {
    options.signal?.throwIfAborted();
    const identifier: TableIdentifier = {
      namespace:
        typeof row.table_namespace === 'string' && row.table_namespace
          ? row.table_namespace.split('.')
          : [],
      name: string(row.table_name, 'table name'),
    };
    const metadataLocation =
      typeof row.metadata_location === 'string'
        ? row.metadata_location
        : undefined;
    if (!metadataLocation) {
      return {
        result: { identifier, metadataLocation, location: undefined },
      };
    }
    let location =
      row.indexed_metadata_location === metadataLocation &&
      typeof row.indexed_table_location === 'string'
        ? row.indexed_table_location
        : undefined;
    const toClean =
      location !== undefined && options.overlappingLocation !== undefined
        ? { identifier, metadataLocation }
        : undefined;
    let toIndex: TableLocationIndexEntry | undefined;
    if (location === undefined) {
      try {
        const metadata = await readTableMetadata(this.io, metadataLocation);
        location =
          typeof metadata.location === 'string' && metadata.location
            ? metadata.location
            : undefined;
        if (location !== undefined) {
          toIndex = { identifier, metadataLocation, location };
        }
      } catch (error) {
        if (options.signal?.aborted) {
          throw options.signal.reason ?? error;
        }
      }
    }
    return {
      result: { identifier, metadataLocation, location },
      ...(toIndex && { toIndex }),
      ...(toClean && { toClean }),
    };
  }

  private async updateTableLocationIndex(
    toIndex: readonly TableLocationIndexEntry[],
    toClean: readonly TableLocationCleanupEntry[],
    options: ListTableLocationsOptions,
  ): Promise<void> {
    if (!toIndex.length && !toClean.length) {
      return;
    }
    await transaction(this.pool, async (client) => {
      for (const table of toClean) {
        options.signal?.throwIfAborted();
        const key = this.key(table.identifier);
        await client.query(
          'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
            'catalog_name = $1 AND table_namespace = $2 ' +
            'AND table_name = $3 ' +
            'AND EXISTS (SELECT 1 FROM iceberg_tables WHERE ' +
            'catalog_name = $1 AND table_namespace = $2 ' +
            'AND table_name = $3 ' +
            'AND metadata_location = $4)',
          [...key, table.metadataLocation],
        );
      }
      for (const table of toIndex) {
        options.signal?.throwIfAborted();
        const { rows: current } = await client.query(
          'SELECT metadata_location FROM iceberg_tables WHERE ' +
            tableKey +
            this.objectFilter('table') +
            ' FOR UPDATE',
          this.key(table.identifier),
        );
        if (current[0]?.metadata_location === table.metadataLocation) {
          await this.writeTableLocation(
            client,
            this.key(table.identifier),
            table.metadataLocation,
            table.location,
          );
        }
      }
    });
  }
}
