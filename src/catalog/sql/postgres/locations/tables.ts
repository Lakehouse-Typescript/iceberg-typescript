import type {
  CatalogTableLocation,
  ListTableLocationsOptions,
} from '../../../types.js';
import {
  resolveIndexedTableLocation,
} from '../../locations/table-location.js';
import { tableLocationSelect } from '../../locations/table-location-query.js';
import type {
  ResolvedTableLocation,
  TableLocationCleanupEntry,
  TableLocationIndexEntry,
} from '../../locations/table-location.js';
import { tableLocationPrefixHashes } from '../../locations/location.js';
import { tableLocationPrefixCandidateQueries } from './prefix-candidates.js';
import { tableKey, transaction } from '../database.js';
import { PostgreSQLCatalogCommitPointers } from '../pointers/commit.js';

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
    let query = tableLocationSelect(
      options.includeNamespaceLocation === true,
      '$1',
    );
    const parameters: unknown[] = [this.name];
    if (prefixes && rootHashes?.length) {
      query =
        'WITH candidate_keys AS (' +
        tableLocationPrefixCandidateQueries + ' UNION SELECT ' +
        'catalog_name, table_namespace, table_name FROM ' +
        'iceberg_catalog_table_location_dirty WHERE catalog_name = $1) ' +
        tableLocationSelect(
          options.includeNamespaceLocation === true,
          '$1',
          'candidate_keys',
        );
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

  private resolveTableLocation(
    row: Record<string, unknown>,
    options: ListTableLocationsOptions,
  ): Promise<ResolvedTableLocation> {
    return resolveIndexedTableLocation(this.io, row, options);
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
