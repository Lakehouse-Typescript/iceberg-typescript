import { catalogCommitConflictError, catalogError } from '../../../errors.js';
import type { StatementSync } from 'node:sqlite';

import { isRecord } from '../../../../metadata/index.js';
import {
  readMetastorePointer,
} from '../../catalog/metadata.js';

import {
  metadataCleanupCandidates,
  metadataReferences,
} from '../../maintenance/retention.js';
import type {
  MetadataCleanupOptions,
  MetadataCleanupResult,
  MetadataHistoryChange,
} from '../../maintenance/retention.js';
import type { FileIO } from '../../../../io/files/file-io.js';

import {
  assertLocationWithinRoot,
  createStorageLocationPathCache,
  locationsOverlap,
  tableLocationPrefixHashes,
  tableLocationOverlapPrefixHashes,
} from '../../locations/location.js';
import type { StorageLocationPathCache } from '../../locations/location.js';


import type {
  CatalogOperationOptions,
  TableIdentifier,
} from '../../../types.js';


import {
  objectRelation,
  objectKey,
  assertSQLiteCleanupClaims,
  queueSQLiteMetadataCleanup,
  sqliteCleanupExists,
  sqliteCleanupQueue,
} from '../database.js';
import type { CatalogObjectKey, CatalogObjectKind } from '../database.js';
import { SQLiteCatalogObjectListings } from '../catalog/object-listings.js';

function isMissingTypeColumn(message: unknown, expected: string): boolean {
  return typeof message === 'string' && (
    message === expected || (
      expected === 'no such column: iceberg_type' &&
      /^no such column: [A-Za-z_][A-Za-z\d]*\.iceberg_type$/u.test(message)
    )
  );
}

export class SQLiteCatalogPointers extends SQLiteCatalogObjectListings {

  protected get managesMetadataCleanup(): boolean {
    return sqliteCleanupExists(this.db);
  }

  async runMetadataCleanup(
    options: MetadataCleanupOptions = {},
  ): Promise<MetadataCleanupResult> {
    if (!this.managesMetadataCleanup) {
      throw catalogError(
        'INVALID_OPERATION', 'Managed remote metadata cleanup is disabled',
      );
    }
    const { drainMetadataCleanup } =
      await import('../../maintenance/cleanup.js');
    return drainMetadataCleanup(
      sqliteCleanupQueue(
        this.db, this.name,
        (work) => this.withTransaction(work),
        () => this.hasRecordType(),
      ),
      this.io,
      options,
    );
  }

  protected assertCleanupReferences(
    locations: string[], state?: Parameters<typeof metadataReferences>[1],
  ): void {
    assertSQLiteCleanupClaims(this.db, metadataReferences(locations, state));
  }

  protected enqueueMetadataCleanup(
    changes: readonly MetadataHistoryChange[],
  ): void {
    queueSQLiteMetadataCleanup(
      this.db, metadataCleanupCandidates(this.name, changes),
    );
  }

  protected objectKey(id: TableIdentifier): CatalogObjectKey {
    return objectKey(this.name, id);
  }

  protected readPointer(
    key: CatalogObjectKey,
    kind: CatalogObjectKind,
  ): string | undefined {
    if (kind === 'function' && !this.hasFunctionRelation()) {
      return;
    }
    const row = this.db
      .prepare(
        'SELECT metadata_location FROM ' +
          `${objectRelation(kind)}` +
          ' WHERE catalog_name = ? AND table_namespace = ? AND table_name ' +
          '= ?' +
          this.objectFilter(kind),
      )
      .get(...key);
    if (!row) {
      return;
    }
    if (typeof row.metadata_location !== 'string' || !row.metadata_location) {
      throw catalogError(
        'INVALID_METADATA',
        'Invalid SQLite catalog metadata pointer',
      );
    }
    return row.metadata_location;
  }

  async tableExists(
    id: TableIdentifier,
    { signal }: CatalogOperationOptions = {},
  ): Promise<boolean> {
    signal?.throwIfAborted();
    return this.readPointer(this.objectKey(id), 'table') !== undefined;
  }

  async viewExists(
    id: TableIdentifier,
    { signal }: CatalogOperationOptions = {},
  ): Promise<boolean> {
    signal?.throwIfAborted();
    return this.readPointer(this.objectKey(id), 'view') !== undefined;
  }

  protected async readMetadata<T>(
    key: CatalogObjectKey,
    kind: CatalogObjectKind,
    read: (io: FileIO, location: string) => Promise<T>,
  ): Promise<{ metadata: T; metadataLocation: string }> {
    return readMetastorePointer(
      this.readPointer(key, kind),
      () => this.readPointer(key, kind),
      (location) => read(this.io, location),
      'No such SQLite catalog ' + kind + ' ' + key.slice(1).join('.'),
    );
  }

  protected prepareTableWrite(
    typed: string,
    legacy: string,
    missingType: string,
  ): StatementSync {
    try {
      return this.db.prepare(typed);
    } catch (error) {
      if (
        !isRecord(error) ||
        error.code !== 'ERR_SQLITE_ERROR' ||
        error.errcode !== 1 ||
        !isMissingTypeColumn(error.message, missingType)
      ) {
        throw error;
      }
      // Another catalog connection can upgrade the schema between prepares.
      return this.db.prepare(this.hasRecordType() ? typed : legacy);
    }
  }

  protected swapPointer(
    key: CatalogObjectKey,
    kind: CatalogObjectKind,
    expected: string,
    location: string,
    tableLocation?: string,
  ): void {
    this.assertStorageTransactionIdle();
    const sql =
      `UPDATE ${objectRelation(
        kind)} SET metadata_location = ?, previous_metadata_location = ? ` +
      ('WHERE catalog_name = ? AND table_namespace = ? AND table_name = ' +
        '? AND metadata_location = ?');
    const update =
      kind === 'table'
        ? this.prepareTableWrite(
            sql + " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)",
            sql,
            'no such column: iceberg_type',
          )
        : this.db.prepare(sql + this.objectFilter(kind));
    const changed = update.run(location, expected, ...key, expected).changes;
    if (!changed) {
      throw catalogCommitConflictError();
    }
    if (kind === 'table' && tableLocation !== undefined) {
      this.writeTableLocation(key, location, tableLocation);
    }
  }

  protected writeTableLocation(
    key: CatalogObjectKey,
    metadataLocation: string,
    tableLocation: string,
    allowDirty = false,
    requireReservation = false,
    isNewTable = false,
  ): void {
    const pathCache = createStorageLocationPathCache();
    assertLocationWithinRoot(
      this.warehouse, tableLocation, 'INVALID_ARGUMENT', pathCache,
    );
    assertLocationWithinRoot(
      this.warehouse, metadataLocation, 'INVALID_METADATA', pathCache,
    );
    const hasReservation = this.checkTableLocationReservations(
      key, tableLocation, requireReservation, isNewTable, pathCache,
    );
    if (!allowDirty) {
      const typedFilter = this.hasRecordType()
        ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
        : '';
      const dirty = this.db.prepare(
        'SELECT 1 FROM iceberg_catalog_table_location_dirty AS dirty ' +
          'JOIN iceberg_tables AS t ON t.catalog_name = dirty.catalog_name ' +
          'AND t.table_namespace = dirty.table_namespace AND ' +
          't.table_name = dirty.table_name WHERE NOT (' +
          'dirty.catalog_name = ? AND dirty.table_namespace = ? AND ' +
          'dirty.table_name = ?)' + typedFilter + ' LIMIT 1',
      ).get(...key);
      if (dirty) {
        throw catalogError(
          'INVALID_OPERATION',
          'Could not verify existing table locations',
        );
      }
    }
    const current = this.db.prepare(
      'SELECT metadata_location, table_location FROM ' +
        'iceberg_catalog_table_locations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).get(...key);
    const locationChanged = current?.table_location !== tableLocation;
    const metadataLocationChanged =
      current?.metadata_location !== metadataLocation;
    this.assertTableLocationDoesNotOverlap(key, tableLocation, pathCache);
    if (locationChanged) {
      this.db.prepare(
        'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
          'catalog_name = ? AND table_namespace = ? AND table_name = ?',
      ).run(...key);
    }
    if (metadataLocationChanged) {
      this.db.prepare(
        'DELETE FROM iceberg_catalog_table_metadata_prefixes WHERE ' +
          'catalog_name = ? AND table_namespace = ? AND table_name = ?',
      ).run(...key);
    }
    this.db.prepare(
      'INSERT INTO iceberg_catalog_table_locations (' +
        'catalog_name, table_namespace, table_name, metadata_location, ' +
        'table_location) VALUES (?, ?, ?, ?, ?) ' +
        'ON CONFLICT (catalog_name, table_namespace, table_name) DO UPDATE ' +
        'SET metadata_location = excluded.metadata_location, ' +
        'table_location = excluded.table_location',
    ).run(...key, metadataLocation, tableLocation);
    const prefixes = locationChanged
      ? tableLocationPrefixHashes(tableLocation, pathCache)
      : undefined;
    if (prefixes) {
      const insert = this.db.prepare(
        'INSERT INTO iceberg_catalog_table_location_prefixes (' +
          'catalog_name, table_namespace, table_name, prefix_hash, ' +
          'is_table_root) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING',
      );
      for (const prefix of prefixes) {
        insert.run(...key, prefix.hash, prefix.isRoot ? 1 : 0);
      }
    }
    const metadataPrefixes = metadataLocationChanged
      ? tableLocationPrefixHashes(metadataLocation, pathCache)
      : undefined;
    if (metadataPrefixes) {
      const insert = this.db.prepare(
        'INSERT INTO iceberg_catalog_table_metadata_prefixes (' +
          'catalog_name, table_namespace, table_name, prefix_hash, ' +
          'is_metadata_root) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING',
      );
      for (const prefix of metadataPrefixes) {
        insert.run(...key, prefix.hash, prefix.isRoot ? 1 : 0);
      }
    }
    this.db.prepare(
      'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);
    if (hasReservation) {
      this.db.prepare(
        'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
          'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
          'AND table_location = ?',
      ).run(...key, tableLocation);
    }
  }

  private checkTableLocationReservations(
    key: CatalogObjectKey,
    tableLocation: string,
    requireReservation: boolean,
    isNewTable: boolean,
    pathCache: StorageLocationPathCache,
  ): boolean {
    const now = Date.now();
    const reservation = this.db.prepare(
      'SELECT table_location FROM ' +
        'iceberg_catalog_table_location_reservations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
        'AND expires_at_ms > ?',
    ).get(...key, now);
    const hasReservation = reservation?.table_location === tableLocation;
    if (requireReservation && !hasReservation) {
      throw catalogCommitConflictError(
        'Staged table location reservation is missing or expired',
      );
    }
    if (isNewTable && reservation && !requireReservation) {
      throw catalogCommitConflictError(
        'A staged table creation is already active', 'CATALOG_ALREADY_EXISTS',
      );
    }
    const reserved = this.db.prepare(
      'SELECT table_location FROM ' +
        'iceberg_catalog_table_location_reservations WHERE expires_at_ms > ? ' +
        'AND NOT (catalog_name = ? AND table_namespace = ? AND ' +
        'table_name = ?)',
    ).all(now, ...key);
    for (const row of reserved) {
      if (
        typeof row.table_location !== 'string' ||
        locationsOverlap(tableLocation, row.table_location, pathCache)
      ) {
        throw catalogCommitConflictError(
          'Table locations must not overlap', 'CATALOG_ALREADY_EXISTS',
        );
      }
    }
    return hasReservation;
  }

  protected assertTableLocationDoesNotOverlap(
    key: CatalogObjectKey,
    tableLocation: string,
    pathCache: StorageLocationPathCache = createStorageLocationPathCache(),
    overlapCode: 'CATALOG_ALREADY_EXISTS' | 'INVALID_ARGUMENT' =
      'CATALOG_ALREADY_EXISTS',
  ): void {
    const assertWithScan = () => {
      const existing = this.db.prepare(
        'SELECT table_location FROM iceberg_catalog_table_locations WHERE ' +
          'NOT (catalog_name = ? AND table_namespace = ? AND table_name = ?)',
      ).all(...key);
      for (const row of existing) {
        if (
          typeof row.table_location !== 'string' ||
          locationsOverlap(tableLocation, row.table_location, pathCache)
        ) {
          throw catalogError(overlapCode, 'Table locations must not overlap');
        }
      }
    };
    const prefixes = tableLocationOverlapPrefixHashes(
      tableLocation, pathCache,
    );
    if (!prefixes) {
      assertWithScan();
      return;
    }
    const incomplete = this.db.prepare(
      'SELECT 1 FROM iceberg_catalog_table_locations AS locations WHERE ' +
        'NOT (catalog_name = ? AND table_namespace = ? AND table_name = ?) ' +
        'AND (locations.table_location IS NULL OR NOT EXISTS (' +
        'SELECT 1 FROM iceberg_catalog_table_location_prefixes AS prefixes ' +
        'WHERE prefixes.catalog_name = locations.catalog_name AND ' +
        'prefixes.table_namespace = locations.table_namespace AND ' +
        'prefixes.table_name = locations.table_name)) LIMIT 1',
    ).get(...key);
    if (incomplete) {
      assertWithScan();
      return;
    }
    const values = (count: number) => count
      ? `VALUES ${Array.from({ length: count }, () => '(?)').join(', ')}`
      : 'SELECT NULL WHERE 0';
    const all = [...prefixes.all];
    const roots = [...prefixes.roots];
    const batchSize = 400;
    for (let offset = 0; offset < all.length; offset += batchSize) {
      const allBatch = all.slice(offset, offset + batchSize);
      const rootBatch = roots.slice(offset, offset + batchSize);
      const existing = this.db.prepare(
        'WITH probe_all(prefix_hash) AS (' + values(allBatch.length) + '), ' +
          'probe_roots(prefix_hash) AS (' + values(rootBatch.length) + ') ' +
          'SELECT DISTINCT locations.table_location FROM ' +
          'iceberg_catalog_table_location_prefixes AS prefixes JOIN ' +
          'probe_all ON probe_all.prefix_hash = prefixes.prefix_hash ' +
          'JOIN iceberg_catalog_table_locations AS locations USING ' +
          '(catalog_name, table_namespace, table_name) WHERE ' +
          'prefixes.is_table_root = 1 AND ' +
          'NOT (locations.catalog_name = ? AND ' +
          'locations.table_namespace = ? AND locations.table_name = ?) ' +
          'UNION SELECT DISTINCT locations.table_location FROM ' +
          'iceberg_catalog_table_location_prefixes AS prefixes JOIN ' +
          'probe_roots ON probe_roots.prefix_hash = prefixes.prefix_hash ' +
          'JOIN iceberg_catalog_table_locations AS locations USING ' +
          '(catalog_name, table_namespace, table_name) WHERE ' +
          'NOT (locations.catalog_name = ? AND ' +
          'locations.table_namespace = ? AND locations.table_name = ?)',
      ).all(
        ...allBatch,
        ...rootBatch,
        ...key,
        ...key,
      );
      for (const row of existing) {
        if (
          typeof row.table_location !== 'string' ||
          locationsOverlap(tableLocation, row.table_location, pathCache)
        ) {
          throw catalogError(overlapCode, 'Table locations must not overlap');
        }
      }
    }
  }

  protected deleteTableLocation(key: CatalogObjectKey): void {
    this.db.prepare(
      'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);
    this.db.prepare(
      'DELETE FROM iceberg_catalog_table_metadata_prefixes WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);
    this.db.prepare(
      'DELETE FROM iceberg_catalog_table_locations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);
    this.db.prepare(
      'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);
  }
}
