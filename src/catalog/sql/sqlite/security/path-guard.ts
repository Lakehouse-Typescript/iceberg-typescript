import {
  matchesApprovedTableStorage, tableStorageApprovals,
} from '../../locations/approved-storage.js';
import type {
  TableIdentifier, TableStoragePlacement,
} from '../../../types.js';
import { catalogError } from '../../../errors.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import type { TableMetadata } from '../../../../metadata/index.js';
import {
  allowedTableSnapshotFiles,
  hasSnapshotPathsOutsideLocation,
  validateTablePaths,
} from '../../locations/table-paths.js';
import type { CatalogObjectKey } from '../database.js';
import { SQLiteCatalogPointers } from '../pointers/pointers.js';
import {
  assertLocationStrictlyWithinRoot,
  assertLocationWithinRoot,
  createStorageLocationPathCache,
  isLocationStrictlyWithinRoot,
  metastoreDirectory,
  metastoreLocation,
  tableLocationOverlapPrefixHashes,
} from '../../locations/location.js';
import type { StorageLocationPathCache } from '../../locations/location.js';
import {
  assertTableLocationDoesNotOverlapOtherNamespaces,
} from '../../locations/namespace-boundary.js';
import { assertProbesDoNotOverlap, matchesTableReservation }
  from '../../locations/reservation-overlap.js';
import { addTableLocationIndexRow } from '../../locations/indexed-rows.js';
import type { UnregisteredTableReservation } from
  '../../locations/reservation-overlap.js';
import type { EncryptionOptions } from '../../../../encryption/index.js';

export class SQLiteCatalogPathGuard extends SQLiteCatalogPointers {
  protected crossNamespaceRegistration = false;

  get allowsCrossNamespaceRegistration(): boolean {
    return this.crossNamespaceRegistration;
  }

  hasApprovedTableStorage(
    id: TableIdentifier,
    metadata: TableStoragePlacement,
  ): boolean {
    return matchesApprovedTableStorage(
      this.tableStorageApproval(this.objectKey(id)), metadata,
    );
  }

  protected tableStorageApproval(key: CatalogObjectKey) {
    return this.db.prepare(
      'SELECT approved_storage_location, approved_storage_uuid ' +
        `FROM ${tableStorageApprovals} WHERE catalog_name = ? AND ` +
        'table_namespace = ? AND table_name = ?',
    ).get(...key);
  }

  protected setTableStorageApproval(
    key: CatalogObjectKey,
    metadata?: TableStoragePlacement,
  ): void {
    if (!metadata) {
      this.db.prepare(
        `DELETE FROM ${tableStorageApprovals} WHERE catalog_name = ? AND ` +
          'table_namespace = ? AND table_name = ?',
      ).run(...key);
      return;
    }
    this.db.prepare(
      `INSERT INTO ${tableStorageApprovals} (` +
        'catalog_name, table_namespace, table_name, ' +
        'approved_storage_location, approved_storage_uuid) ' +
        'VALUES (?, ?, ?, ?, ?) ' +
        'ON CONFLICT (catalog_name, table_namespace, table_name) ' +
        'DO UPDATE SET ' +
        'approved_storage_location = excluded.approved_storage_location, ' +
        'approved_storage_uuid = excluded.approved_storage_uuid',
    ).run(
      ...key, metadata.location, metadata['table-uuid']?.toLowerCase() ?? null,
    );
  }

  protected async validateTablePathsAgainstCatalog(
    metadata: TableMetadata,
    key: CatalogObjectKey,
    options: {
      metadataLocation?: string;
      previousMetadata?: TableMetadata;
      pathCache?: StorageLocationPathCache;
      encryption?: EncryptionOptions;
      allowEncryptedSnapshots?: boolean;
      includeSnapshotFiles?: boolean;
      reclaimReservation?: UnregisteredTableReservation | undefined;
      recoveringAcrossNamespaces?: boolean;
    } = {},
  ): Promise<ReadonlySet<string>> {
    const pathCache = options.pathCache ?? createStorageLocationPathCache();
    const namespace = key[1] ? key[1].split('.') : [];
    const namespaceProperties = this.namespacePropertiesForTable(namespace);
    const namespaceLocation = metastoreDirectory(
      namespaceProperties.location ??
        metastoreLocation(this.warehouse, ...namespace),
      this.storage !== undefined,
    );
    assertLocationWithinRoot(
      this.warehouse, namespaceLocation, 'INVALID_METADATA', pathCache,
    );
    const outsideNamespace = !isLocationStrictlyWithinRoot(
      namespaceLocation, metadata.location, pathCache,
    );
    const approved = outsideNamespace && !options.recoveringAcrossNamespaces &&
      this.hasApprovedTableStorage({ namespace, name: key[2] }, metadata);
    if (options.recoveringAcrossNamespaces || approved) {
      assertLocationStrictlyWithinRoot(
        this.warehouse, metadata.location, 'INVALID_METADATA', pathCache,
      );
    } else {
      assertLocationStrictlyWithinRoot(
        namespaceLocation, metadata.location, 'INVALID_METADATA', pathCache,
      );
      assertTableLocationDoesNotOverlapOtherNamespaces(
        metadata.location,
        namespace,
        this.listNamespaceLocations(),
        this.warehouse,
        this.storage !== undefined,
        'INVALID_METADATA',
        pathCache,
      );
    }
    const previousLocation = this.readPointer(key, 'table');
    let allowedSnapshotFiles: ReadonlySet<string> | undefined;
    if (
      previousLocation && options.includeSnapshotFiles !== false &&
      hasSnapshotPathsOutsideLocation(metadata, pathCache)
    ) {
      const previous = options.previousMetadata ??
        await readTableMetadata(this.io, previousLocation);
      allowedSnapshotFiles = await allowedTableSnapshotFiles(
        this.io,
        this.warehouse,
        previous,
        [],
        {
          ...options,
          pathCache,
          assertNoReservedLocationOverlap: (
            locations, cache, tableLocationProbe,
          ) => this.assertNoOverlappingReservedLocations(
            key, locations, cache, tableLocationProbe,
          ),
        },
      );
    }
    return validateTablePaths(this.io, metadata, {
      warehouse: this.warehouse,
      ...options,
      pathCache,
      ...(allowedSnapshotFiles !== undefined && { allowedSnapshotFiles }),
      assertNoReservedLocationOverlap: (
        locations, cache, tableLocationProbe,
      ) => this.assertNoOverlappingReservedLocations(
        key, locations, cache, tableLocationProbe, undefined,
        options.reclaimReservation,
      ),
    });
  }

  protected async otherTableLocations(
    key: CatalogObjectKey,
    reclaimReservation?: UnregisteredTableReservation,
  ): Promise<string[]> {
    const locations = new Map<string, string>();
    for (const row of this.db.prepare(
      'SELECT catalog_name, table_namespace, table_name, ' +
        'metadata_location, table_location FROM ' +
        'iceberg_catalog_table_locations WHERE NOT (' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?)',
    ).all(...key)) {
      addTableLocationIndexRow(row, locations);
    }
    for (const [reservationKey, location] of
      this.reservedTableLocations(key, reclaimReservation)) {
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
    pathCache: StorageLocationPathCache = createStorageLocationPathCache(),
    tableLocationProbe = true,
    tableLocationOverlapCode: 'CATALOG_ALREADY_EXISTS' | 'INVALID_ARGUMENT' =
      'INVALID_ARGUMENT',
    reclaimReservation?: UnregisteredTableReservation,
  ): Promise<void> {
    const probes = [...new Set(locations)];
    const prefixes = reclaimReservation
      ? undefined
      : probes.map((location) =>
        tableLocationOverlapPrefixHashes(location, pathCache)
      );
    if (!prefixes || prefixes.some((prefix) => prefix === undefined)) {
      assertProbesDoNotOverlap(
        probes,
        await this.otherTableLocations(key, reclaimReservation),
        pathCache,
        tableLocationProbe,
        tableLocationOverlapCode,
      );
      return;
    }
    const all = [...new Set(prefixes.flatMap((prefix) => prefix?.all ?? []))];
    const roots = [...new Set(
      prefixes.flatMap((prefix) => prefix?.roots ?? []),
    )];
    if (all.length && roots.length) {
      const dirty = this.prepareTableWrite(
        'SELECT 1 FROM iceberg_catalog_table_location_dirty AS dirty ' +
          'JOIN iceberg_tables AS t ON t.catalog_name = dirty.catalog_name ' +
          'AND t.table_namespace = dirty.table_namespace AND ' +
          't.table_name = dirty.table_name WHERE ' +
          'NOT (dirty.catalog_name = ? AND dirty.table_namespace = ? ' +
          'AND dirty.table_name = ?) ' +
          "AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL) " +
          'LIMIT 1',
        'SELECT 1 FROM iceberg_catalog_table_location_dirty AS dirty ' +
          'JOIN iceberg_tables AS t ON t.catalog_name = dirty.catalog_name ' +
          'AND t.table_namespace = dirty.table_namespace AND ' +
          't.table_name = dirty.table_name WHERE ' +
          'NOT (dirty.catalog_name = ? AND dirty.table_namespace = ? ' +
          'AND dirty.table_name = ?) LIMIT 1',
        'no such column: iceberg_type',
      ).get(...key);
      const unindexed = this.prepareTableWrite(
        'SELECT 1 FROM iceberg_tables AS t LEFT JOIN ' +
          'iceberg_catalog_table_locations AS locations ON ' +
          'locations.catalog_name = t.catalog_name AND ' +
          'locations.table_namespace = t.table_namespace AND ' +
          'locations.table_name = t.table_name WHERE ' +
          'NOT (t.catalog_name = ? AND t.table_namespace = ? AND ' +
          't.table_name = ?) AND (t.metadata_location IS NULL OR ' +
          'locations.metadata_location IS NOT t.metadata_location OR ' +
          'locations.table_location IS NULL) AND ' +
          "(t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL) LIMIT 1",
        'SELECT 1 FROM iceberg_tables AS t LEFT JOIN ' +
          'iceberg_catalog_table_locations AS locations ON ' +
          'locations.catalog_name = t.catalog_name AND ' +
          'locations.table_namespace = t.table_namespace AND ' +
          'locations.table_name = t.table_name WHERE ' +
          'NOT (t.catalog_name = ? AND t.table_namespace = ? AND ' +
          't.table_name = ?) AND (t.metadata_location IS NULL OR ' +
          'locations.metadata_location IS NOT t.metadata_location OR ' +
          'locations.table_location IS NULL) LIMIT 1',
        'no such column: iceberg_type',
      ).get(...key);
      if (dirty || unindexed) {
        assertProbesDoNotOverlap(
          probes,
          await this.otherTableLocations(key),
          pathCache,
          tableLocationProbe,
          tableLocationOverlapCode,
        );
        return;
      }
      const missingPrefixes = this.db.prepare(
        'SELECT 1 FROM iceberg_catalog_table_locations AS locations WHERE ' +
          'NOT (locations.catalog_name = ? AND ' +
          'locations.table_namespace = ? AND locations.table_name = ?) ' +
          'AND (NOT EXISTS (SELECT 1 FROM ' +
          'iceberg_catalog_table_location_prefixes AS prefixes WHERE ' +
          'prefixes.catalog_name = locations.catalog_name AND ' +
          'prefixes.table_namespace = locations.table_namespace AND ' +
          'prefixes.table_name = locations.table_name) OR NOT EXISTS (' +
          'SELECT 1 FROM iceberg_catalog_table_metadata_prefixes AS prefixes ' +
          'WHERE prefixes.catalog_name = locations.catalog_name AND ' +
          'prefixes.table_namespace = locations.table_namespace AND ' +
          'prefixes.table_name = locations.table_name)) LIMIT 1',
      ).get(...key);
      if (missingPrefixes) {
        assertProbesDoNotOverlap(
          probes,
          await this.otherTableLocations(key),
          pathCache,
          tableLocationProbe,
          tableLocationOverlapCode,
        );
        return;
      }
    }
    const reserved = this.indexedTableLocations(key, all, roots);
    for (const [reservationKey, location] of this.reservedTableLocations(key)) {
      reserved.set(reservationKey, location);
    }
    assertProbesDoNotOverlap(
      probes, [...reserved.values()], pathCache, tableLocationProbe,
      tableLocationOverlapCode,
    );
  }

  private indexedTableLocations(
    key: CatalogObjectKey,
    all: readonly string[],
    roots: readonly string[],
  ): Map<string, string> {
    const reserved = new Map<string, string>();
    const values = (count: number) => count
      ? `VALUES ${Array.from({ length: count }, () => '(?)').join(', ')}`
      : 'SELECT NULL WHERE 0';
    const queryBatchSize = 400;
    for (let offset = 0; offset < all.length; offset += queryBatchSize) {
      const allBatch = all.slice(offset, offset + queryBatchSize);
      const rootBatch = roots.slice(offset, offset + queryBatchSize);
      const rows = this.db.prepare(
        'WITH probe_all(prefix_hash) AS (' + values(allBatch.length) + '), ' +
          'probe_roots(prefix_hash) AS (' + values(rootBatch.length) + '), ' +
          'candidate_keys AS (' +
          'SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
          'prefixes.table_name FROM ' +
          'iceberg_catalog_table_location_prefixes AS prefixes JOIN ' +
          'probe_all ON probe_all.prefix_hash = prefixes.prefix_hash ' +
          'WHERE prefixes.is_table_root = 1 ' +
          'UNION SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
          'prefixes.table_name FROM ' +
          'iceberg_catalog_table_location_prefixes AS prefixes JOIN ' +
          'probe_roots ON probe_roots.prefix_hash = prefixes.prefix_hash ' +
          'UNION SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
          'prefixes.table_name FROM ' +
          'iceberg_catalog_table_metadata_prefixes AS prefixes JOIN ' +
          'probe_all ON probe_all.prefix_hash = prefixes.prefix_hash ' +
          'WHERE prefixes.is_metadata_root = 1 ' +
          'UNION SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
          'prefixes.table_name FROM ' +
          'iceberg_catalog_table_metadata_prefixes AS prefixes JOIN ' +
          'probe_roots ON probe_roots.prefix_hash = prefixes.prefix_hash) ' +
          'SELECT locations.catalog_name, locations.table_namespace, ' +
          'locations.table_name, locations.metadata_location, ' +
          'locations.table_location FROM candidate_keys AS candidates JOIN ' +
          'iceberg_catalog_table_locations AS locations USING ' +
          '(catalog_name, table_namespace, table_name) WHERE NOT (' +
          'locations.catalog_name = ? AND ' +
          'locations.table_namespace = ? AND locations.table_name = ?)',
      ).all(
        ...allBatch,
        ...rootBatch,
        ...key,
      );
      for (const row of rows) {
        addTableLocationIndexRow(row, reserved);
      }
    }
    return reserved;
  }

  private reservedTableLocations(
    key: CatalogObjectKey,
    reclaimReservation?: UnregisteredTableReservation,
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
        typeof row.table_location === 'string' &&
        !matchesTableReservation(row, reclaimReservation)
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
