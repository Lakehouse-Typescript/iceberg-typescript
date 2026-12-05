import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import { string } from '../../../../metadata/index.js';
import type {
  CatalogTableLocation,
  ListTableLocationsOptions,
  TableIdentifier,
} from '../../../types.js';
import { tableLocationPrefixHashes } from '../../locations/location.js';
import { tableKey, transaction } from '../database.js';
import { PostgreSQLCatalogCommitPointers } from '../pointers/commit.js';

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
  ): Promise<Record<string, unknown>[]> {
    const prefixes =
      options.overlappingLocation === undefined
        ? undefined
        : tableLocationPrefixHashes(options.overlappingLocation);
    const rootHashes = prefixes?.filter((prefix) => prefix.isRoot).map(
      (prefix) => prefix.hash,
    );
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
    if (prefixes && rootHashes?.length) {
      query =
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
        'catalog_name, table_namespace, table_name FROM ' +
        'iceberg_catalog_table_location_dirty WHERE catalog_name = $1) ' +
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
        rootHashes,
      );
    }
    const typeFilter = this.typedRecords
      ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
      : " AND coalesce(to_jsonb(t)->>'iceberg_type', 'TABLE') = 'TABLE'";
    if (options.identifier) {
      const namespaceParameter = parameters.length + 1;
      const nameParameter = parameters.length + 2;
      query += ` AND t.table_namespace = $${namespaceParameter} ` +
        `AND t.table_name = $${nameParameter}`;
      parameters.push(
        options.identifier.namespace.join('.'),
        options.identifier.name,
      );
    }
    const { rows } = await this.pool.query(query + typeFilter, parameters);
    return rows;
  }

  private async resolveTableLocation(
    row: Record<string, unknown>,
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
    const indexedMetadataLocation =
      typeof row.indexed_metadata_location === 'string'
        ? row.indexed_metadata_location
        : undefined;
    const indexedLocation =
      typeof row.indexed_table_location === 'string'
        ? row.indexed_table_location
        : undefined;
    let location =
      indexedMetadataLocation === metadataLocation
        ? indexedLocation
        : undefined;
    const toClean =
      location !== undefined && options.overlappingLocation !== undefined
        ? { identifier, metadataLocation }
        : undefined;
    let toIndex: TableLocationIndexEntry | undefined;
    if (location === undefined) {
      try {
        const metadata = await readTableMetadata(this.io, metadataLocation);
        if (
          indexedLocation !== undefined &&
          indexedMetadataLocation !== undefined &&
          indexedMetadataLocation !== metadataLocation &&
          metadata.location !== indexedLocation
        ) {
          return {
            result: { identifier, metadataLocation, location: indexedLocation },
          };
        }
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
    if (!toIndex.length) {
      for (const table of toClean) {
        options.signal?.throwIfAborted();
        const key = this.key(table.identifier);
        await this.pool.query(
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
            true,
          );
        }
      }
    });
  }
}
