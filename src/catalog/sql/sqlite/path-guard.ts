import { catalogError } from '../../errors.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import type { TableMetadata } from '../../../metadata/index.js';
import {
  allowedTableSnapshotFiles,
  hasSnapshotPathsOutsideLocation,
  validateTablePaths,
} from '../table-paths.js';
import type { CatalogObjectKey } from './common.js';
import { SQLiteCatalogPointers } from './pointers.js';
import { locationsOverlap } from '../location.js';
import type { EncryptionOptions } from '../../../encryption/index.js';

export class SQLiteCatalogPathGuard extends SQLiteCatalogPointers {
  protected async validateTablePathsAgainstCatalog(
    metadata: TableMetadata,
    key: CatalogObjectKey,
    options: {
      metadataLocation?: string;
      encryption?: EncryptionOptions;
      allowEncryptedSnapshots?: boolean;
      includeSnapshotFiles?: boolean;
    } = {},
  ): Promise<ReadonlySet<string>> {
    const reservedLocations = await this.otherTableLocations(key);
    const previousLocation = this.readPointer(key, 'table');
    let allowedSnapshotFiles: ReadonlySet<string> | undefined;
    if (
      previousLocation && options.includeSnapshotFiles !== false &&
      hasSnapshotPathsOutsideLocation(metadata)
    ) {
      const previous = await readTableMetadata(this.io, previousLocation);
      allowedSnapshotFiles = await allowedTableSnapshotFiles(
        this.io, this.warehouse, previous, reservedLocations, options,
      );
    }
    return validateTablePaths(this.io, metadata, {
      warehouse: this.warehouse,
      ...options,
      ...(allowedSnapshotFiles !== undefined && { allowedSnapshotFiles }),
      reservedLocations,
    });
  }

  protected async otherTableLocations(
    key: CatalogObjectKey,
  ): Promise<string[]> {
    const locations = new Map<string, string>();
    for (const row of this.db.prepare(
      'SELECT catalog_name, table_namespace, table_name, ' +
        'metadata_location, table_location FROM ' +
        'iceberg_catalog_table_locations WHERE NOT (' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?)',
    ).all(...key)) {
      if (
        typeof row.catalog_name === 'string' &&
        typeof row.table_namespace === 'string' &&
        typeof row.table_name === 'string' &&
        typeof row.table_location === 'string'
      ) {
        locations.set(
          `${row.catalog_name}\0${row.table_namespace}\0${row.table_name}`,
          row.table_location,
        );
      }
      if (
        typeof row.catalog_name === 'string' &&
        typeof row.table_namespace === 'string' &&
        typeof row.table_name === 'string' &&
        typeof row.metadata_location === 'string'
      ) {
        locations.set(
          `${row.catalog_name}\0${row.table_namespace}\0${row.table_name}` +
            '\0metadata',
          row.metadata_location,
        );
      }
    }
    for (const [reservationKey, location] of this.reservedTableLocations(key)) {
      locations.set(reservationKey, location);
    }

    // Resolve table locations from metadata when external writers changed it.
    const typedFilter = this.hasRecordType()
      ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
      : '';
    const active = this.prepareTableWrite(
      'SELECT t.catalog_name, t.table_namespace, t.table_name, ' +
        't.metadata_location, ' +
        'locations.metadata_location AS indexed_metadata_location, ' +
        'locations.table_location AS indexed_table_location ' +
        'FROM iceberg_tables AS t LEFT JOIN ' +
        'iceberg_catalog_table_locations AS locations ON ' +
        'locations.catalog_name = t.catalog_name AND ' +
        'locations.table_namespace = t.table_namespace AND ' +
        'locations.table_name = t.table_name WHERE t.catalog_name = ?' +
        typedFilter,
      'SELECT t.catalog_name, t.table_namespace, t.table_name, ' +
        't.metadata_location, ' +
        'NULL AS indexed_metadata_location, NULL AS indexed_table_location ' +
        'FROM iceberg_tables AS t WHERE t.catalog_name = ?',
      'no such column: iceberg_type',
    ).all(this.name);
    for (const row of active) {
      if (
        row.catalog_name === key[0] && row.table_namespace === key[1] &&
        row.table_name === key[2]
      ) {
        continue;
      }
      if (typeof row.metadata_location !== 'string') {
        throw catalogError(
          'INVALID_OPERATION',
          'Could not verify existing table locations',
        );
      }
      const cachedLocation =
        row.indexed_metadata_location === row.metadata_location &&
        typeof row.indexed_table_location === 'string'
          ? row.indexed_table_location
          : undefined;
      const metadataLocation = row.metadata_location;
      let tableLocation = cachedLocation;
      if (tableLocation === undefined) {
        tableLocation =
          (await readTableMetadata(this.io, metadataLocation)).location;
      }
      if (typeof tableLocation !== 'string' || !tableLocation) {
        throw catalogError(
          'INVALID_OPERATION',
          'Could not verify existing table locations',
        );
      }
      const tableKey =
        `${String(row.catalog_name)}\0${String(row.table_namespace)}\0` +
        `${String(row.table_name)}`;
      locations.set(tableKey, tableLocation);
      locations.set(tableKey + '\0metadata', metadataLocation);
      if (cachedLocation === undefined) {
        const key: CatalogObjectKey = [
          String(row.catalog_name),
          String(row.table_namespace),
          String(row.table_name),
        ];
        this.withTransaction(() => {
          if (this.readPointer(key, 'table') === metadataLocation) {
            this.writeTableLocation(key, metadataLocation, tableLocation, true);
          }
        });
      }
    }
    return [...locations.values()];
  }

  protected async assertNoOverlappingReservedLocations(
    key: CatalogObjectKey,
    locations: readonly string[],
  ): Promise<void> {
    const [tableLocation, ...referencedLocations] = [
      ...new Set(locations),
    ];
    const reservedLocations = await this.otherTableLocations(key);
    if (
      tableLocation !== undefined &&
      reservedLocations.some((reserved) =>
        locationsOverlap(tableLocation, reserved)
      )
    ) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Table locations must not overlap',
      );
    }
    if (
      referencedLocations.some((referenced) =>
        reservedLocations.some((reserved) =>
          locationsOverlap(referenced, reserved)
        )
      )
    ) {
      throw catalogError(
        'INVALID_METADATA',
        'Table metadata references a path overlapping another table',
      );
    }
  }

  private reservedTableLocations(
    key: CatalogObjectKey,
  ): [string, string][] {
    const result: [string, string][] = [];
    for (const row of this.db.prepare(
      'SELECT catalog_name, table_namespace, table_name, table_location ' +
        'FROM iceberg_catalog_table_location_reservations WHERE ' +
        'expires_at_ms > ? AND NOT (' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?)',
    ).all(Date.now(), ...key)) {
      if (
        typeof row.catalog_name === 'string' &&
        typeof row.table_namespace === 'string' &&
        typeof row.table_name === 'string' &&
        typeof row.table_location === 'string'
      ) {
        result.push([
          `${row.catalog_name}\0${row.table_namespace}\0${row.table_name}` +
            '\0reservation',
          row.table_location,
        ]);
      }
    }
    return result;
  }
}
