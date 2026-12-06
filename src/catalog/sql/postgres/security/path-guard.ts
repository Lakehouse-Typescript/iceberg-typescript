import { catalogError } from '../../../errors.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import type { TableMetadata } from '../../../../metadata/index.js';
import {
  allowedTableSnapshotFiles,
  hasSnapshotPathsOutsideLocation,
  validateTablePaths,
} from '../../locations/table-paths.js';
import type { TableKey } from '../database.js';
import { tableKey, transaction } from '../database.js';
import { PostgreSQLCatalogPointers } from '../pointers/pointers.js';
import {
  assertLocationStrictlyWithinRoot,
  assertLocationWithinRoot,
  createStorageLocationPathCache,
  locationsOverlap,
  metastoreDirectory,
  metastoreLocation,
  tableLocationOverlapPrefixHashes,
  type StorageLocationPathCache,
  type TableLocationOverlapPrefixHashes,
} from '../../locations/location.js';
import {
  assertTableLocationDoesNotOverlapOtherNamespaces,
} from '../../locations/namespace-boundary.js';
import type { EncryptionOptions } from '../../../../encryption/index.js';
import { UnverifiedTableLocationsError } from '../../locations/errors.js';
import {
  indexedTableLocationCandidates,
} from './indexed-location-candidates.js';
import { sameTableOwnedPaths } from './same-table-paths.js';

export class PostgreSQLCatalogPathGuard extends PostgreSQLCatalogPointers {
  protected async validateTablePathsAgainstCatalog(
    metadata: TableMetadata,
    key: TableKey,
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
    const pathsUnchanged = options.previousMetadata !== undefined &&
      sameTableOwnedPaths(options.previousMetadata, metadata);
    if (
      pathsUnchanged && options.metadataLocation !== undefined &&
      options.includeSnapshotFiles !== true
    ) {
      return validateTablePaths(this.io, metadata, {
        warehouse: this.warehouse,
        ...options,
        pathCache,
        includeSnapshotFiles: false,
      });
    }
    const skipPathOverlapCheck = pathsUnchanged &&
      options.includeSnapshotFiles !== true;
    const includeSnapshotFiles = options.includeSnapshotFiles !== false &&
      !pathsUnchanged;
    const namespace = key[1] ? key[1].split('.') : [];
    const namespaceProperties =
      await this.namespacePropertiesForTable(namespace);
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
      await this.listNamespaceLocations({
        overlapLocation: metadata.location,
      }),
      this.warehouse,
      this.storage !== undefined,
      'INVALID_METADATA',
      pathCache,
    );
    const previousLocation = await this.pointer(key, 'table');
    let allowedSnapshotFiles: ReadonlySet<string> | undefined;
    if (
      previousLocation && includeSnapshotFiles &&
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
            key,
            metadata['table-uuid'],
            locations,
            cache,
            tableLocationProbe,
          ),
        },
      );
    }
    if (skipPathOverlapCheck) {
      await this.assertNoUnverifiedTableLocations(key);
    }
    return validateTablePaths(this.io, metadata, {
      warehouse: this.warehouse,
      ...options,
      pathCache,
      ...(pathsUnchanged && { includeSnapshotFiles: false }),
      ...(allowedSnapshotFiles !== undefined && { allowedSnapshotFiles }),
      ...(!skipPathOverlapCheck && {
        assertNoReservedLocationOverlap: (
          locations: readonly string[],
          cache: StorageLocationPathCache,
          tableLocationProbe?: boolean,
        ) => this.assertNoOverlappingReservedLocations(
          key,
          metadata['table-uuid'],
          locations,
          cache,
          tableLocationProbe,
        ),
      }),
    });
  }

  protected async otherTableLocations(
    key: TableKey,
    tableUuid?: string,
  ): Promise<string[]> {
    const locations = new Map<string, string>();
    await this.addIndexedTableLocations(key, tableUuid, locations);
    const reservations = await this.reservedTableLocations(key);
    for (const [reservationKey, location] of reservations) {
      locations.set(reservationKey, location);
    }
    await this.addActiveTableLocations(key, tableUuid, locations);
    await this.assertNoUnverifiedTableLocations(key);
    return [...locations.values()];
  }

  protected async assertNoOverlappingReservedLocations(
    key: TableKey,
    tableUuid: string | undefined,
    locations: readonly string[],
    pathCache: StorageLocationPathCache = createStorageLocationPathCache(),
    tableLocationProbe = true,
    tableLocationOverlapCode: 'CATALOG_ALREADY_EXISTS' | 'INVALID_ARGUMENT' =
      'INVALID_ARGUMENT',
  ): Promise<void> {
    const probes = [...new Set(locations)];
    const prefixes = probes.length <= 4_096
      ? probes.map((location) =>
        tableLocationOverlapPrefixHashes(location, pathCache)
      )
      : undefined;
    if (!prefixes) {
      const reserved = await this.otherTableLocations(key, tableUuid);
      this.assertProbesDoNotOverlap(
        probes,
        reserved,
        pathCache,
        tableLocationProbe,
        tableLocationOverlapCode,
      );
      return;
    }
    const verifiedPrefixes = prefixes.filter(
      (prefix): prefix is TableLocationOverlapPrefixHashes =>
        prefix !== undefined,
    );
    if (verifiedPrefixes.length !== prefixes.length) {
      const reserved = await this.otherTableLocations(key, tableUuid);
      this.assertProbesDoNotOverlap(
        probes,
        reserved,
        pathCache,
        tableLocationProbe,
        tableLocationOverlapCode,
      );
      return;
    }
    const rows = await indexedTableLocationCandidates(
      this.pool,
      key,
      verifiedPrefixes,
      Date.now(),
      this.typedRecords,
    );
    if (rows[0]?.unverified === true) {
      const reserved = await this.otherTableLocations(key, tableUuid);
      this.assertProbesDoNotOverlap(
        probes,
        reserved,
        pathCache,
        tableLocationProbe,
        tableLocationOverlapCode,
      );
      return;
    }
    const reserved = new Map<string, string>();
    for (const row of rows) {
      if (row.is_reservation === true) {
        if (
          typeof row.catalog_name === 'string' &&
          typeof row.table_namespace === 'string' &&
          typeof row.table_name === 'string' &&
          typeof row.table_location === 'string'
        ) {
          reserved.set(
            `${row.catalog_name}\0${row.table_namespace}\0${row.table_name}` +
              '\0reservation',
            row.table_location,
          );
        }
        continue;
      }
      if (await this.isSharedTableLocation(key, tableUuid, row)) {
        continue;
      }
      if (
        typeof row.catalog_name !== 'string' ||
        typeof row.table_namespace !== 'string' ||
        typeof row.table_name !== 'string'
      ) {
        continue;
      }
      const objectKey =
        `${row.catalog_name}\0${row.table_namespace}\0${row.table_name}`;
      if (typeof row.table_location === 'string') {
        reserved.set(objectKey, row.table_location);
      }
      if (typeof row.metadata_location === 'string') {
        reserved.set(objectKey + '\0metadata', row.metadata_location);
      }
    }
    this.assertProbesDoNotOverlap(
      probes,
      [...reserved.values()],
      pathCache,
      tableLocationProbe,
      tableLocationOverlapCode,
    );
  }

  private assertProbesDoNotOverlap(
    probes: readonly string[],
    reserved: readonly string[],
    pathCache: StorageLocationPathCache,
    tableLocationProbe = true,
    tableLocationOverlapCode: 'CATALOG_ALREADY_EXISTS' | 'INVALID_ARGUMENT' =
      'INVALID_ARGUMENT',
  ): void {
    const tableLocation = tableLocationProbe ? probes[0] : undefined;
    const referencedLocations = tableLocationProbe ? probes.slice(1) : probes;
    if (
      tableLocation !== undefined &&
      reserved.some((location) =>
        locationsOverlap(tableLocation, location, pathCache)
      )
    ) {
      throw catalogError(
        tableLocationOverlapCode, 'Table locations must not overlap',
      );
    }
    if (
      referencedLocations.some((referenced) =>
        reserved.some((location) =>
          locationsOverlap(referenced, location, pathCache)
        )
      )
    ) {
      throw catalogError(
        'INVALID_METADATA',
        'Table metadata references a path overlapping another table',
      );
    }
  }

  protected async assertNoUnverifiedTableLocations(
    key: TableKey,
  ): Promise<void> {
    const dirty = await this.pool.query(
      'SELECT 1 FROM iceberg_catalog_table_location_dirty AS dirty ' +
        'JOIN iceberg_tables AS t ON t.catalog_name = dirty.catalog_name ' +
        'AND t.table_namespace = dirty.table_namespace AND ' +
        't.table_name = dirty.table_name WHERE NOT (' +
        'dirty.catalog_name = $1 AND dirty.table_namespace = $2 AND ' +
        'dirty.table_name = $3)' +
        (this.typedRecords
          ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
          : '') + ' LIMIT 1',
      key,
    );
    if (dirty.rows.length) {
      throw new UnverifiedTableLocationsError();
    }
  }

  private async addIndexedTableLocations(
    key: TableKey,
    tableUuid: string | undefined,
    locations: Map<string, string>,
  ): Promise<void> {
    const indexed = await this.pool.query(
      'SELECT catalog_name, table_namespace, table_name, ' +
        'metadata_location, table_location FROM ' +
        'iceberg_catalog_table_locations WHERE NOT (' +
        'catalog_name = $1 AND table_namespace = $2 AND table_name = $3)',
      key,
    );
    for (const row of indexed.rows) {
      if (await this.isSharedTableLocation(key, tableUuid, row)) {
        continue;
      }
      this.addIndexedLocation(row, locations);
    }
  }

  private addIndexedLocation(
    row: Record<string, unknown>,
    locations: Map<string, string>,
  ): void {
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

  private async addActiveTableLocations(
    key: TableKey,
    tableUuid: string | undefined,
    locations: Map<string, string>,
  ): Promise<void> {
    const typeFilter = this.typedRecords
      ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
      : " AND coalesce(to_jsonb(t)->>'iceberg_type', 'TABLE') = 'TABLE'";
    const active = await this.pool.query(
      'SELECT t.catalog_name, t.table_namespace, t.table_name, ' +
        't.metadata_location, ' +
        'locations.metadata_location AS indexed_metadata_location, ' +
        'locations.table_location AS indexed_table_location ' +
        'FROM iceberg_tables AS t LEFT JOIN ' +
        'iceberg_catalog_table_locations AS locations ON ' +
        'locations.catalog_name = t.catalog_name AND ' +
        'locations.table_namespace = t.table_namespace AND ' +
        'locations.table_name = t.table_name WHERE t.catalog_name = $1' +
        typeFilter,
      [this.name],
    );
    const updates: {
      key: TableKey;
      metadataLocation: string;
      tableLocation: string;
    }[] = [];
    for (const row of active.rows) {
      if (await this.isSharedTableLocation(key, tableUuid, row)) {
        continue;
      }
      if (
        row.catalog_name === key[0] && row.table_namespace === key[1] &&
        row.table_name === key[2]
      ) {
        continue;
      }
      if (typeof row.metadata_location !== 'string') {
        throw new UnverifiedTableLocationsError();
      }
      const cachedLocation =
        row.indexed_metadata_location === row.metadata_location &&
        typeof row.indexed_table_location === 'string'
          ? row.indexed_table_location
          : undefined;
      const tableLocation = cachedLocation ??
        (await readTableMetadata(this.io, row.metadata_location)).location;
      if (typeof tableLocation !== 'string' || !tableLocation) {
        throw new UnverifiedTableLocationsError();
      }
      locations.set(
        `${String(row.catalog_name)}\0${String(row.table_namespace)}\0` +
          `${String(row.table_name)}`,
        tableLocation,
      );
      locations.set(
        `${String(row.catalog_name)}\0${String(row.table_namespace)}\0` +
          `${String(row.table_name)}\0metadata`,
        row.metadata_location,
      );
      if (cachedLocation === undefined) {
        updates.push({
          key: [
            String(row.catalog_name),
            String(row.table_namespace),
            String(row.table_name),
          ],
          metadataLocation: row.metadata_location,
          tableLocation,
        });
      }
    }
    await this.refreshActiveTableLocations(updates);
  }

  private async refreshActiveTableLocations(
    updates: readonly {
      key: TableKey;
      metadataLocation: string;
      tableLocation: string;
    }[],
  ): Promise<void> {
    if (!updates.length) {
      return;
    }
    await transaction(this.pool, async (client) => {
      for (const update of updates) {
        const { rows } = await client.query(
          'SELECT metadata_location FROM iceberg_tables WHERE ' +
            tableKey + ' FOR UPDATE',
          update.key,
        );
        if (rows[0]?.metadata_location !== update.metadataLocation) {
          continue;
        }
        await this.writeTableLocation(
          client,
          update.key,
          update.metadataLocation,
          update.tableLocation,
          true,
        );
      }
    });
  }

  private async reservedTableLocations(
    key: TableKey,
  ): Promise<[string, string][]> {
    const result: [string, string][] = [];
    const reservations = await this.pool.query(
      'SELECT catalog_name, table_namespace, table_name, table_location ' +
        'FROM iceberg_catalog_table_location_reservations WHERE ' +
        'expires_at_ms > $1 AND NOT (catalog_name = $2 AND ' +
        'table_namespace = $3 AND table_name = $4)',
      [Date.now(), ...key],
    );
    for (const row of reservations.rows) {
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
