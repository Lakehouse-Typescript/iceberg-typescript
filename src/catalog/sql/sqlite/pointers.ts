import { catalogCommitConflictError, catalogError } from '../../errors.js';
import type { StatementSync } from 'node:sqlite';

import { isRecord } from '../../../metadata/index.js';
import {
  readMetastorePointer,
} from '../metadata.js';

import {
  metadataCleanupCandidates,
  metadataReferences,
} from '../retention.js';
import type {
  MetadataCleanupOptions,
  MetadataCleanupResult,
  MetadataHistoryChange,
} from '../retention.js';
import type { FileIO } from '../../../io/file-io.js';

import {
  assertLocationWithinRoot,
  locationsOverlap,
  tableLocationPrefixHashes,
} from '../location.js';


import type {
  TableIdentifier,
} from '../../types.js';


import {
  objectRelation,
  objectKey,
  assertSQLiteCleanupClaims,
  queueSQLiteMetadataCleanup,
  sqliteCleanupExists,
  sqliteCleanupQueue,
} from './common.js';
import type { CatalogObjectKey, CatalogObjectKind } from './common.js';
import { SQLiteCatalogObjectListings } from './object-listings.js';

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
    const { drainMetadataCleanup } = await import('../cleanup.js');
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

  tableExists(id: TableIdentifier): boolean {
    return this.readPointer(this.objectKey(id), 'table') !== undefined;
  }

  viewExists(id: TableIdentifier): boolean {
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
        error.message !== missingType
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
    assertLocationWithinRoot(this.warehouse, tableLocation);
    assertLocationWithinRoot(
      this.warehouse, metadataLocation, 'INVALID_METADATA',
    );
    const hasReservation = this.checkTableLocationReservations(
      key, tableLocation, requireReservation, isNewTable,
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
    const existing = this.db.prepare(
      'SELECT table_location FROM iceberg_catalog_table_locations WHERE ' +
        'NOT (catalog_name = ? AND table_namespace = ? AND table_name = ?)',
    ).all(...key);
    for (const row of existing) {
      if (
        typeof row.table_location !== 'string' ||
        locationsOverlap(tableLocation, row.table_location)
      ) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS',
          'Table locations must not overlap',
        );
      }
    }
    const current = this.db.prepare(
      'SELECT table_location FROM iceberg_catalog_table_locations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).get(...key);
    const locationChanged = current?.table_location !== tableLocation;
    if (locationChanged) {
      this.db.prepare(
        'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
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
      ? tableLocationPrefixHashes(tableLocation)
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
        locationsOverlap(tableLocation, row.table_location)
      ) {
        throw catalogCommitConflictError(
          'Table locations must not overlap', 'CATALOG_ALREADY_EXISTS',
        );
      }
    }
    return hasReservation;
  }

  protected deleteTableLocation(key: CatalogObjectKey): void {
    this.db.prepare(
      'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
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
