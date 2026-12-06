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
  locationsOverlap,
  metastoreDirectory,
  metastoreLocation,
  tableLocationOverlapPrefixHashes,
} from '../../locations/location.js';
import type { StorageLocationPathCache } from '../../locations/location.js';
import {
  assertTableLocationDoesNotOverlapOtherNamespaces,
} from '../../locations/namespace-boundary.js';
import type { EncryptionOptions } from '../../../../encryption/index.js';

export class SQLiteCatalogPathGuard extends SQLiteCatalogPointers {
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
        key, locations, cache, tableLocationProbe,
      ),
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
    pathCache: StorageLocationPathCache = createStorageLocationPathCache(),
    tableLocationProbe = true,
    tableLocationOverlapCode: 'CATALOG_ALREADY_EXISTS' | 'INVALID_ARGUMENT' =
      'INVALID_ARGUMENT',
  ): Promise<void> {
    const probes = [...new Set(locations)];
    const prefixes = probes.map((location) =>
      tableLocationOverlapPrefixHashes(location, pathCache)
    );
    if (prefixes.some((prefix) => prefix === undefined)) {
      this.assertProbesDoNotOverlap(
        probes,
        await this.otherTableLocations(key),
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
        this.assertProbesDoNotOverlap(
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
        this.assertProbesDoNotOverlap(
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
    this.assertProbesDoNotOverlap(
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
        if (
          typeof row.catalog_name !== 'string' ||
          typeof row.table_namespace !== 'string' ||
          typeof row.table_name !== 'string'
        ) {
          continue;
        }
        const tableKey =
          `${row.catalog_name}\0${row.table_namespace}\0${row.table_name}`;
        if (typeof row.table_location === 'string') {
          reserved.set(tableKey, row.table_location);
        }
        if (typeof row.metadata_location === 'string') {
          reserved.set(tableKey + '\0metadata', row.metadata_location);
        }
      }
    }
    return reserved;
  }

  private assertProbesDoNotOverlap(
    probes: readonly string[],
    reservedLocations: readonly string[],
    pathCache: StorageLocationPathCache,
    tableLocationProbe: boolean,
    tableLocationOverlapCode: 'CATALOG_ALREADY_EXISTS' | 'INVALID_ARGUMENT',
  ): void {
    const tableLocation = tableLocationProbe ? probes[0] : undefined;
    const referencedLocations = tableLocationProbe ? probes.slice(1) : probes;
    if (
      tableLocation !== undefined &&
      reservedLocations.some((reserved) =>
        locationsOverlap(tableLocation, reserved, pathCache)
      )
    ) {
      throw catalogError(
        tableLocationOverlapCode,
        'Table locations must not overlap',
      );
    }
    if (
      referencedLocations.some((referenced) =>
        reservedLocations.some((reserved) =>
          locationsOverlap(referenced, reserved, pathCache)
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
