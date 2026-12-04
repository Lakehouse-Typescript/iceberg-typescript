import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import { string } from '../../../../metadata/schema/values.js';
import type {
  CatalogTableLocation,
  ListTableLocationsOptions,
  TableIdentifier,
} from '../../../types.js';
import {
  createStorageLocationPathCache,
  tableLocationPrefixHashes,
} from '../../locations/location.js';
import type { StorageLocationPathCache } from '../../locations/location.js';
import { SQLiteCatalogCommitPointers } from '../pointers/commit.js';

interface TableLocationIndexEntry {
  identifier: TableIdentifier;
  metadataLocation: string;
  location: string;
}

interface TableLocationCleanupEntry {
  identifier: TableIdentifier;
  metadataLocation: string;
}

/** SQLITE_BUSY (5) or SQLITE_LOCKED (6), including extended codes. */
function isSQLiteLockError(error: unknown): boolean {
  const code = typeof error === 'object' && error !== null &&
      'errcode' in error
    ? error.errcode
    : undefined;
  if (typeof code !== 'number') {
    return false;
  }
  const baseCode = code & 0xff;
  return baseCode === 5 || baseCode === 6;
}

interface ResolvedTableLocation {
  result: CatalogTableLocation;
  toIndex?: TableLocationIndexEntry;
  toClean?: TableLocationCleanupEntry;
}

export class SQLiteCatalogTableLocations extends SQLiteCatalogCommitPointers {
  async listTableLocations(
    options: ListTableLocationsOptions = {},
  ): Promise<readonly CatalogTableLocation[]> {
    return this.listTableLocationsWithPathCache(
      options, createStorageLocationPathCache(),
    );
  }

  protected async listTableLocationsWithPathCache(
    options: ListTableLocationsOptions,
    pathCache: StorageLocationPathCache,
  ): Promise<readonly CatalogTableLocation[]> {
    options.signal?.throwIfAborted();
    const rows = this.tableLocationRows(options, pathCache);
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
    if (!this.holdsStorageTransaction) {
      this.tryUpdateTableLocationIndex(toIndex, toClean);
    }
    return resolved;
  }

  /**
   * Repairing the index while listing is only an optimization: the results
   * above are already correct, and writes maintain the index themselves. When
   * another connection holds the write lock, skip the repair at once instead
   * of failing or blocking a read; a later read or write repairs the index.
   */
  private tryUpdateTableLocationIndex(
    toIndex: readonly TableLocationIndexEntry[],
    toClean: readonly TableLocationCleanupEntry[],
  ): void {
    if (!toIndex.length && !toClean.length) {
      return;
    }
    const setting = this.db.prepare('PRAGMA busy_timeout').get();
    const timeout = typeof setting?.timeout === 'number'
      ? setting.timeout
      : 0;
    this.db.exec('PRAGMA busy_timeout = 0');
    try {
      this.updateTableLocationIndex(toIndex, toClean);
    } catch (error) {
      if (!isSQLiteLockError(error)) {
        throw error;
      }
    } finally {
      this.db.exec('PRAGMA busy_timeout = ' + timeout);
    }
  }

  private tableLocationRows(
    options: ListTableLocationsOptions,
    pathCache: StorageLocationPathCache,
  ): Record<string, unknown>[] {
    const prefixes =
      options.overlappingLocation === undefined
        ? undefined
        : tableLocationPrefixHashes(options.overlappingLocation, pathCache);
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
      'locations.table_name = t.table_name WHERE t.catalog_name = ?';
    const parameters: (string | number)[] = [this.name];
    if (prefixes && rootHashes?.length) {
      const placeholders = prefixes.map(() => '?').join(', ');
      const rootPlaceholders = rootHashes.map(() => '?').join(', ');
      query =
        'WITH candidate_keys AS (' +
        'SELECT catalog_name, table_namespace, table_name FROM ' +
        'iceberg_catalog_table_location_prefixes WHERE catalog_name = ? ' +
        'AND ((is_table_root = 1 AND prefix_hash IN (' +
        placeholders +
        ')) ' +
        'OR prefix_hash IN (' + rootPlaceholders +
        ')) UNION SELECT catalog_name, table_namespace, ' +
        'table_name FROM iceberg_catalog_table_location_dirty ' +
        'WHERE catalog_name = ?) ' +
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
        'locations.table_name = t.table_name WHERE t.catalog_name = ?';
      parameters.splice(
        0,
        parameters.length,
        this.name,
        ...prefixes.map((prefix) => prefix.hash),
        ...rootHashes,
        this.name,
        this.name,
      );
    }
    const typeFilter = this.hasRecordType()
      ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
      : '';
    if (options.identifier) {
      query += ' AND t.table_namespace = ? AND t.table_name = ?';
      parameters.push(
        options.identifier.namespace.join('.'),
        options.identifier.name,
      );
    }
    return this.db
      .prepare(query + typeFilter)
      .all(...parameters);
  }

  private async resolveTableLocation(
    row: Record<string, unknown>,
    options: ListTableLocationsOptions,
  ): Promise<ResolvedTableLocation> {
    options.signal?.throwIfAborted();
    const identifier: TableIdentifier = {
      namespace: typeof row.table_namespace === 'string' &&
          row.table_namespace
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

  private updateTableLocationIndex(
    toIndex: readonly TableLocationIndexEntry[],
    toClean: readonly TableLocationCleanupEntry[],
  ): void {
    this.withTransaction(() => {
      for (const table of toClean) {
        this.db
          .prepare(
            'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
              'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
              'AND EXISTS (SELECT 1 FROM iceberg_tables WHERE ' +
              'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
              'AND metadata_location = ?)',
          )
          .run(
            ...this.objectKey(table.identifier),
            ...this.objectKey(table.identifier),
            table.metadataLocation,
          );
      }
      for (const table of toIndex) {
        const key = this.objectKey(table.identifier);
        if (this.readPointer(key, 'table') === table.metadataLocation) {
          this.writeTableLocation(
            key, table.metadataLocation, table.location, true,
          );
        }
      }
    });
  }
}
