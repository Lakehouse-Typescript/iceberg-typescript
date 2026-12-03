import { catalogCommitConflictError, catalogError } from '../../../errors.js';
import {
  parseMetadata,
  stringifyIcebergJson,
} from '../../../../metadata/index.js';
import type { TableMetadata } from '../../../../metadata/types.js';
import type { TableIdentifier } from '../../../types.js';
import {
  assertLocationWithinRoot,
  createStorageLocationPathCache,
  locationsOverlap,
  stagedTableLocationReservationLifetimeMs,
} from '../../locations/location.js';
import type { StorageLocationPathCache } from '../../locations/location.js';
import { SQLiteCatalogTableLocations } from './tables.js';
import type { CatalogObjectKey } from '../database.js';

function assertNoOverlap(
  location: string,
  rows: readonly Record<string, unknown>[],
  pathCache: StorageLocationPathCache,
): void {
  for (const row of rows) {
    if (
      typeof row.table_location !== 'string' ||
      locationsOverlap(location, row.table_location, pathCache)
    ) {
      throw catalogCommitConflictError(
        'Table locations must not overlap', 'CATALOG_ALREADY_EXISTS',
      );
    }
  }
}

export class SQLiteCatalogLocationReservations
  extends SQLiteCatalogTableLocations
{
  reserveTableLocation(id: TableIdentifier, metadata: TableMetadata): void {
    const key = this.objectKey(id);
    const location = metadata.location;
    const metadataJson = stringifyIcebergJson(metadata);
    const pathCache = createStorageLocationPathCache();
    assertLocationWithinRoot(
      this.warehouse, location, 'INVALID_ARGUMENT', pathCache,
    );
    this.withTransaction(() => {
      const now = Date.now();
      this.db.prepare(
        'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
          'expires_at_ms <= ?',
      ).run(now);
      if (this.strictNamespaces && !this.namespaceExists(id.namespace)) {
        throw catalogCommitConflictError(
          'No such SQLite catalog namespace ' + key[1], 'CATALOG_NOT_FOUND',
        );
      }
      this.assertReservationKeyAvailable(key, now);
      this.assertLocationAvailable(key, location, now, pathCache);
      this.db.prepare(
        'INSERT INTO iceberg_catalog_table_location_reservations (' +
          'catalog_name, table_namespace, table_name, table_location, ' +
          'metadata_json, expires_at_ms) VALUES (?, ?, ?, ?, ?, ?)',
      ).run(
        ...key,
        location,
        metadataJson,
        now + stagedTableLocationReservationLifetimeMs,
      );
    });
  }

  releaseTableLocationReservation(
    id: TableIdentifier,
    location: string,
  ): void {
    this.withTransaction(() => {
      this.db.prepare(
        'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
          'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
          'AND table_location = ?',
      ).run(...this.objectKey(id), location);
    });
  }

  loadStagedTableMetadata(
    id: TableIdentifier,
  ): TableMetadata | undefined {
    const row = this.db.prepare(
      'SELECT metadata_json FROM ' +
        'iceberg_catalog_table_location_reservations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
        'AND expires_at_ms > ?',
    ).get(...this.objectKey(id), Date.now());
    if (row?.metadata_json === undefined) {
      return;
    }
    if (typeof row.metadata_json !== 'string') {
      throw catalogError(
        'INVALID_METADATA', 'Invalid staged table metadata',
      );
    }
    return parseMetadata(row.metadata_json);
  }

  private assertReservationKeyAvailable(
    key: CatalogObjectKey,
    now: number,
  ): void {
    if (
      this.db.prepare(
        'SELECT 1 FROM iceberg_tables WHERE catalog_name = ? AND ' +
          'table_namespace = ? AND table_name = ? UNION ALL ' +
          'SELECT 1 FROM iceberg_catalog_deleted_tabulars WHERE ' +
          'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
          'LIMIT 1',
      ).get(...key, ...key)
    ) {
      throw catalogCommitConflictError(
        'A table or view already exists', 'CATALOG_ALREADY_EXISTS',
      );
    }
    if (
      this.db.prepare(
        'SELECT 1 FROM iceberg_catalog_table_location_reservations WHERE ' +
          'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
          'AND expires_at_ms > ?',
      ).get(...key, now)
    ) {
      throw catalogCommitConflictError(
        'A staged table creation is already active', 'CATALOG_ALREADY_EXISTS',
      );
    }
  }

  private assertLocationAvailable(
    key: CatalogObjectKey,
    location: string,
    now: number,
    pathCache: StorageLocationPathCache,
  ): void {
    const dirtyTypeFilter = this.hasRecordType()
      ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
      : '';
    if (
      this.db.prepare(
        'SELECT 1 FROM iceberg_catalog_table_location_dirty AS dirty ' +
          'JOIN iceberg_tables AS t ON t.catalog_name = dirty.catalog_name ' +
          'AND t.table_namespace = dirty.table_namespace AND ' +
          't.table_name = dirty.table_name WHERE NOT (' +
          'dirty.catalog_name = ? AND dirty.table_namespace = ? AND ' +
          'dirty.table_name = ?)' + dirtyTypeFilter + ' LIMIT 1',
      ).get(...key)
    ) {
      throw catalogError(
        'INVALID_OPERATION', 'Could not verify existing table locations',
      );
    }
    this.assertTableLocationDoesNotOverlap(key, location, pathCache);
    const reservations = this.db.prepare(
      'SELECT table_location FROM ' +
        'iceberg_catalog_table_location_reservations WHERE ' +
        'expires_at_ms > ? AND NOT (' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?)',
    ).all(now, ...key);
    assertNoOverlap(location, reservations, pathCache);
  }
}
