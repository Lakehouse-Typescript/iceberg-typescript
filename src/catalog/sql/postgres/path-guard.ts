import { catalogError } from '../../errors.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import type { TableMetadata } from '../../../metadata/index.js';
import { validateTablePaths } from '../table-paths.js';
import { resolveMetadataPath } from '../../../metadata/location.js';
import {
  isStatisticsPath,
  tableStatisticsEntries,
} from '../../../metadata/statistics.js';
import {
  retainedSnapshotFiles,
} from '../../../maintenance/expiration-files.js';
import type { TableKey } from './common.js';
import { tableKey, transaction } from './common.js';
import { PostgreSQLCatalogPointers } from './pointers.js';
import {
  assertLocationWithinRoot,
  isLocationWithinRoot,
  locationIdentity,
  locationsOverlap,
  tableLocationOverlapPrefixHashes,
} from '../location.js';
import type { EncryptionOptions } from '../../../encryption/index.js';

export class PostgreSQLCatalogPathGuard extends PostgreSQLCatalogPointers {
  protected async validateTablePathsAgainstCatalog(
    metadata: TableMetadata,
    key: TableKey,
    options: {
      metadataLocation?: string;
      encryption?: EncryptionOptions;
      allowEncryptedSnapshots?: boolean;
      includeSnapshotFiles?: boolean;
    } = {},
  ): Promise<ReadonlySet<string>> {
    const previousLocation = await this.pointer(key, 'table');
    let reservedLocations: string[] | undefined;
    let allowedSnapshotFiles: ReadonlySet<string> | undefined;
    if (
      previousLocation && options.includeSnapshotFiles !== false &&
      hasSnapshotPathsOutsideLocation(metadata)
    ) {
      reservedLocations = await this.otherTableLocations(
        key,
        metadata['table-uuid'],
      );
      const previous = await readTableMetadata(this.io, previousLocation);
      allowedSnapshotFiles = await this.allowedSnapshotFiles(
        previous, reservedLocations, options,
      );
    }
    return validateTablePaths(this.io, metadata, {
      warehouse: this.warehouse,
      ...options,
      ...(allowedSnapshotFiles !== undefined && { allowedSnapshotFiles }),
      ...(reservedLocations !== undefined
        ? { reservedLocations }
        : {
          assertNoReservedLocationOverlap: (locations: readonly string[]) =>
            this.assertNoOverlappingReservedLocations(
              key,
              metadata['table-uuid'],
              locations,
            ),
        }),
    });
  }

  private async allowedSnapshotFiles(
    metadata: TableMetadata,
    reservedLocations: readonly string[],
    options: {
      encryption?: EncryptionOptions;
      allowEncryptedSnapshots?: boolean;
    },
  ): Promise<ReadonlySet<string>> {
    assertLocationWithinRoot(
      this.warehouse, metadata.location, 'INVALID_METADATA',
    );
    const snapshots = options.allowEncryptedSnapshots === true &&
        options.encryption === undefined
      ? (metadata.snapshots ?? []).filter(
        (snapshot) => snapshot['key-id'] === undefined,
      )
      : metadata.snapshots;
    const filtered = snapshots === undefined || snapshots === metadata.snapshots
      ? metadata
      : { ...metadata, snapshots };
    const files = await retainedSnapshotFiles(
      this.io, filtered, true, options.encryption,
    );
    const allowed = new Set<string>();
    const metadataHistory = new Set(
      (metadata['metadata-log'] ?? []).map((entry) =>
        locationIdentity(
          resolveMetadataPath(metadata.location, entry['metadata-file']),
        )
      ),
    );
    for (const path of [
      ...[...files].filter((file) =>
        !metadataHistory.has(
          locationIdentity(resolveMetadataPath(metadata.location, file)),
        )
      ),
      ...(metadata.snapshots ?? []).flatMap((snapshot) => [
        snapshot['manifest-list'],
        snapshot['root-manifest'],
        ...(snapshot.manifests ?? []),
      ].filter((value): value is string => value !== undefined)),
    ]) {
      const resolved = resolveMetadataPath(metadata.location, path);
      assertLocationWithinRoot(this.warehouse, resolved, 'INVALID_METADATA');
      if (
        reservedLocations.some((reserved) =>
          locationsOverlap(resolved, reserved)
        )
      ) {
        throw catalogError(
          'INVALID_METADATA',
          'Table metadata references a path overlapping another table',
        );
      }
      allowed.add(locationIdentity(resolved));
    }
    return allowed;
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

  private async assertNoOverlappingReservedLocations(
    key: TableKey,
    tableUuid: string | undefined,
    locations: readonly string[],
  ): Promise<void> {
    const probes = [...new Set(locations)];
    const prefixes = probes.length <= 256
      ? probes.map(tableLocationOverlapPrefixHashes)
      : undefined;
    if (!prefixes || prefixes.some((prefix) => prefix === undefined)) {
      const reserved = await this.otherTableLocations(key, tableUuid);
      this.assertProbesDoNotOverlap(probes, reserved);
      return;
    }
    await this.assertNoUnverifiedTableLocations(key);
    const all = [...new Set(prefixes.flatMap((prefix) => prefix?.all ?? []))];
    const roots = [...new Set(
      prefixes.flatMap((prefix) => prefix?.roots ?? []),
    )];
    const indexed = await this.pool.query(
      'WITH candidate_keys AS (' +
        'SELECT catalog_name, table_namespace, table_name FROM ' +
          'iceberg_catalog_table_location_prefixes WHERE ' +
          '(is_table_root = TRUE AND prefix_hash = ANY($1::text[])) ' +
          'OR prefix_hash = ANY($2::text[]) UNION ' +
        'SELECT catalog_name, table_namespace, table_name FROM ' +
          'iceberg_catalog_table_metadata_prefixes WHERE ' +
          '(is_metadata_root = TRUE AND prefix_hash = ANY($1::text[])) ' +
          'OR prefix_hash = ANY($2::text[])' +
      ') SELECT locations.catalog_name, locations.table_namespace, ' +
        'locations.table_name, locations.metadata_location, ' +
        'locations.table_location FROM candidate_keys AS candidates JOIN ' +
        'iceberg_catalog_table_locations AS locations USING ' +
        '(catalog_name, table_namespace, table_name) WHERE NOT (' +
        'locations.catalog_name = $3 AND ' +
        'locations.table_namespace = $4 AND locations.table_name = $5)',
      [all, roots, ...key],
    );
    const reserved = new Map<string, string>();
    for (const row of indexed.rows) {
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
    const reservations = await this.reservedTableLocations(key);
    for (const [reservationKey, location] of reservations) {
      reserved.set(reservationKey, location);
    }
    this.assertProbesDoNotOverlap(probes, [...reserved.values()]);
  }

  private assertProbesDoNotOverlap(
    probes: readonly string[],
    reserved: readonly string[],
  ): void {
    const [tableLocation, ...referencedLocations] = probes;
    if (
      tableLocation !== undefined &&
      reserved.some((location) => locationsOverlap(tableLocation, location))
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Table locations must not overlap',
      );
    }
    if (
      referencedLocations.some((referenced) =>
        reserved.some((location) => locationsOverlap(referenced, location))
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
      throw catalogError(
        'INVALID_OPERATION',
        'Could not verify existing table locations',
      );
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
      const tableLocation = cachedLocation ??
        (await readTableMetadata(this.io, row.metadata_location)).location;
      if (typeof tableLocation !== 'string' || !tableLocation) {
        throw catalogError(
          'INVALID_OPERATION',
          'Could not verify existing table locations',
        );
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

function hasSnapshotPathsOutsideLocation(metadata: TableMetadata): boolean {
  const paths = [
    ...(metadata.snapshots ?? []).flatMap((snapshot) => [
      snapshot['manifest-list'],
      snapshot['root-manifest'],
      ...(snapshot.manifests ?? []),
    ].filter((value): value is string => value !== undefined)),
    ...[
      ...tableStatisticsEntries(metadata),
      ...(metadata['partition-statistics'] ?? []),
    ].filter(isStatisticsPath).map((file) => file['statistics-path']),
  ];
  return paths.some((path) => {
    try {
      return !isLocationWithinRoot(
        metadata.location,
        resolveMetadataPath(metadata.location, path),
      );
    } catch {
      return true;
    }
  });
}
