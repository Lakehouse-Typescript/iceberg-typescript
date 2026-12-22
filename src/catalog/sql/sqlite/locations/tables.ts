import type {
  CatalogTableLocation,
  ListTableLocationsOptions,
} from '../../../types.js';
import {
  createStorageLocationPathCache,
  tableLocationPrefixHashes,
} from '../../locations/location.js';
import type { StorageLocationPathCache } from '../../locations/location.js';
import {
  resolveIndexedTableLocation,
} from '../../locations/table-location.js';
import { tableLocationSelect } from '../../locations/table-location-query.js';
import type {
  ResolvedTableLocation,
  TableLocationCleanupEntry,
  TableLocationIndexEntry,
} from '../../locations/table-location.js';
import { SQLiteCatalogCommitPointers } from '../pointers/commit.js';
import { isSQLiteAsyncTransactionActive } from '../async-transaction.js';

/** SQLite lock codes and the canonical lock messages returned by Deno. */
function isSQLiteLockError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }
  const code = 'code' in error ? error.code : undefined;
  const errcode = 'errcode' in error ? error.errcode : undefined;
  const errno = 'errno' in error ? error.errno : undefined;
  const message = 'message' in error ? error.message : undefined;
  const numericCode = errcode ?? errno ?? code;
  if (typeof numericCode === 'number') {
    const baseCode = numericCode & 0xff;
    if (baseCode === 5 || baseCode === 6) {
      return true;
    }
  }
  if (
    typeof code === 'string' &&
    /^SQLITE_(?:BUSY|LOCKED)(?:_|$)/.test(code)
  ) {
    return true;
  }
  return typeof message === 'string' &&
    /^database (?:is (?:busy|locked)|(?:table|schema) is locked)(?:$|:)/i.test(
      message.trim(),
    );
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
   * a transaction holds the write lock, skip the repair at once instead of
   * failing or blocking a read. A later read or write repairs the index.
   */
  private tryUpdateTableLocationIndex(
    toIndex: readonly TableLocationIndexEntry[],
    toClean: readonly TableLocationCleanupEntry[],
  ): void {
    if ((!toIndex.length && !toClean.length) || this.storageTransaction ||
      isSQLiteAsyncTransactionActive(this.db)) {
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
      tableLocationSelect(
        options.includeNamespaceLocation === true,
        '?',
      );
    const parameters: (string | number)[] = [this.name];
    if (prefixes && rootHashes?.length) {
      const placeholders = prefixes.map(() => '?').join(', ');
      const rootPlaceholders = rootHashes.map(() => '?').join(', ');
      query =
        'WITH candidate_keys AS (' +
        'SELECT catalog_name, table_namespace, table_name FROM ' +
        'iceberg_catalog_table_location_prefixes WHERE catalog_name = ? ' +
        'AND is_table_root = 1 AND prefix_hash IN (' + placeholders + ') ' +
        'UNION SELECT catalog_name, table_namespace, table_name FROM ' +
        'iceberg_catalog_table_location_prefixes WHERE catalog_name = ? ' +
        'AND prefix_hash IN (' + rootPlaceholders + ') ' +
        'UNION SELECT catalog_name, table_namespace, ' +
        'table_name FROM iceberg_catalog_table_location_dirty ' +
        'WHERE catalog_name = ? ' +
        'UNION SELECT catalog_name, table_namespace, ' +
        'table_name FROM iceberg_catalog_table_locations ' +
        'WHERE prefix_complete = 0 AND catalog_name = ? ' +
        ') ' +
        tableLocationSelect(
          options.includeNamespaceLocation === true,
          '?',
          'candidate_keys',
        );
      parameters.splice(
        0,
        parameters.length,
        this.name,
        ...prefixes.map((prefix) => prefix.hash),
        this.name,
        ...rootHashes,
        this.name,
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

  private resolveTableLocation(
    row: Record<string, unknown>,
    options: ListTableLocationsOptions,
  ): Promise<ResolvedTableLocation> {
    return resolveIndexedTableLocation(this.io, row, options);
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
