import { catalogCommitConflictError, catalogError } from '../../../errors.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import {
  assertLocationWithinRoot,
  isLocationWithinRoot,
  locationsOverlap,
  tableLocationAdvisoryLockKeys,
  tableLocationOverlapPrefixHashes,
  tableLocationPrefixHashes,
} from '../../locations/location.js';
import { tableKey } from '../database.js';
import type { TableKey, PostgreSQLQueries } from '../database.js';
import { PostgreSQLCatalogObjectListings } from '../catalog/object-listings.js';
import { indexedTableLocationSelect } from './indexed-select.js';
import { unregisteredTableLocationReservationExpiresAtMs } from
  '../../locations/base.js';
import type { UnregisteredTableReservation } from
  '../../locations/reservation-overlap.js';

export class PostgreSQLCatalogLocationIndex
  extends PostgreSQLCatalogObjectListings
{
  protected async writeTableLocation(
    client: PostgreSQLQueries,
    key: TableKey,
    metadataLocation: string,
    tableLocation: string,
    allowDirty = false,
    requireReservation = false,
    isNewTable = false,
    allowedDirtyKeys: readonly TableKey[] = [],
    tableUuid?: string,
    allowStableTableLocation = false,
    reclaimReservation?: UnregisteredTableReservation,
  ): Promise<void> {
    assertLocationWithinRoot(this.warehouse, tableLocation);
    assertLocationWithinRoot(
      this.warehouse, metadataLocation, 'INVALID_METADATA',
    );
    let current: Record<string, unknown> | undefined;
    if (allowStableTableLocation && !isNewTable) {
      const { rows } = await client.query(
        'SELECT metadata_location, table_location FROM ' +
          'iceberg_catalog_table_locations WHERE ' + tableKey,
        key,
      );
      current = rows[0];
    }
    if (
      allowStableTableLocation && !allowDirty && !requireReservation &&
      !isNewTable && allowedDirtyKeys.length === 0 &&
      current?.table_location === tableLocation &&
      isLocationWithinRoot(tableLocation, metadataLocation)
    ) {
      await this.assertNoDirtyTableLocations(client, key, allowedDirtyKeys);
      await this.writeTableLocationIndex(
        client, key, metadataLocation, tableLocation, false, current,
      );
      return;
    }
    current = undefined;
    await this.lockTableLocationPaths(
      client,
      isLocationWithinRoot(tableLocation, metadataLocation)
        ? [tableLocation]
        : [tableLocation, metadataLocation],
    );
    if (reclaimReservation) {
      const deleted = await client.query(
        'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
          tableKey + ' AND table_location = $4 AND metadata_json = $5 ' +
          'AND expires_at_ms = $6',
        [
          ...reclaimReservation.key,
          reclaimReservation.location,
          reclaimReservation.metadataJson,
          unregisteredTableLocationReservationExpiresAtMs,
        ],
      );
      if (!deleted.rowCount) {
        throw catalogCommitConflictError('Table location reservation changed');
      }
    }
    const allowPrefixLookup =
      !allowDirty && allowedDirtyKeys.length === 0;
    const checkDirtyWithPrefixLookup =
      allowPrefixLookup && tableUuid !== undefined &&
      tableLocationOverlapPrefixHashes(tableLocation) !== undefined;
    const hasReservation = await this.checkTableLocationReservations(
      client, key, tableLocation, requireReservation, isNewTable,
    );
    if (!allowDirty && !checkDirtyWithPrefixLookup) {
      await this.assertNoDirtyTableLocations(client, key, allowedDirtyKeys);
    }
    await this.assertNoTableLocationOverlap(
      client,
      key,
      metadataLocation,
      tableLocation,
      tableUuid,
      allowPrefixLookup,
      checkDirtyWithPrefixLookup,
    );
    if (!isNewTable) {
      const { rows } = await client.query(
        'SELECT metadata_location, table_location FROM ' +
          'iceberg_catalog_table_locations WHERE ' + tableKey + ' FOR UPDATE',
        key,
      );
      current = rows[0];
    }
    await this.writeTableLocationIndex(
      client,
      key,
      metadataLocation,
      tableLocation,
      hasReservation,
      current,
    );
  }

  private async writeTableLocationIndex(
    client: PostgreSQLQueries,
    key: TableKey,
    metadataLocation: string,
    tableLocation: string,
    hasReservation: boolean,
    current?: Record<string, unknown>,
  ): Promise<void> {
    const locationChanged = current?.table_location !== tableLocation;
    const metadataLocationChanged =
      current?.metadata_location !== metadataLocation;
    if (locationChanged) {
      await client.query(
        'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
          tableKey,
        key,
      );
    }
    if (metadataLocationChanged) {
      await client.query(
        'DELETE FROM iceberg_catalog_table_metadata_prefixes WHERE ' +
          tableKey,
        key,
      );
    }
    await client.query(
      'INSERT INTO iceberg_catalog_table_locations (' +
        'catalog_name, table_namespace, table_name, metadata_location, ' +
        'table_location) VALUES ($1, $2, $3, $4, $5) ' +
        'ON CONFLICT (catalog_name, table_namespace, table_name) DO UPDATE ' +
        'SET metadata_location = EXCLUDED.metadata_location, ' +
        'table_location = EXCLUDED.table_location',
      [...key, metadataLocation, tableLocation],
    );
    const prefixes = locationChanged
      ? tableLocationPrefixHashes(tableLocation)
      : undefined;
    if (prefixes) {
      await client.query(
        'INSERT INTO iceberg_catalog_table_location_prefixes (' +
          'catalog_name, table_namespace, table_name, prefix_hash, ' +
          'is_table_root) SELECT $1, $2, $3, prefixes.prefix_hash, ' +
          'prefixes.is_table_root FROM unnest($4::text[], $5::boolean[]) ' +
          'AS prefixes(prefix_hash, is_table_root) ON CONFLICT DO NOTHING',
        [
          ...key,
          prefixes.map(({ hash }) => hash),
          prefixes.map(({ isRoot }) => isRoot),
        ],
      );
    }
    const metadataPrefixes = metadataLocationChanged
      && !isLocationWithinRoot(tableLocation, metadataLocation)
      ? tableLocationPrefixHashes(metadataLocation)
      : undefined;
    if (metadataPrefixes) {
      await client.query(
        'INSERT INTO iceberg_catalog_table_metadata_prefixes (' +
          'catalog_name, table_namespace, table_name, prefix_hash, ' +
          'is_metadata_root) SELECT $1, $2, $3, prefixes.prefix_hash, ' +
          'prefixes.is_metadata_root FROM unnest($4::text[], ' +
          '$5::boolean[]) AS prefixes(prefix_hash, is_metadata_root) ' +
          'ON CONFLICT DO NOTHING',
        [
          ...key,
          metadataPrefixes.map(({ hash }) => hash),
          metadataPrefixes.map(({ isRoot }) => isRoot),
        ],
      );
    }
    await client.query(
      'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' + tableKey,
      key,
    );
    if (hasReservation) {
      await client.query(
        'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
          tableKey + ' AND table_location = $4',
        [...key, tableLocation],
      );
    }
  }

  private async assertNoDirtyTableLocations(
    client: PostgreSQLQueries,
    key: TableKey,
    allowedDirtyKeys: readonly TableKey[],
  ): Promise<void> {
    const allowedDirty = allowedDirtyKeys.map((_, index) => {
      const parameter = key.length + index * key.length + 1;
      return '(dirty.catalog_name = $' + parameter +
        ' AND dirty.table_namespace = $' + (parameter + 1) +
        ' AND dirty.table_name = $' + (parameter + 2) + ')';
    });
    const dirty = await client.query(
      'SELECT 1 FROM iceberg_catalog_table_location_dirty AS dirty ' +
        'JOIN iceberg_tables AS t ON t.catalog_name = dirty.catalog_name ' +
        'AND t.table_namespace = dirty.table_namespace AND ' +
        't.table_name = dirty.table_name WHERE NOT (' +
        'dirty.catalog_name = $1 AND dirty.table_namespace = $2 AND ' +
        'dirty.table_name = $3)' +
        (allowedDirty.length
          ? ' AND NOT (' + allowedDirty.join(' OR ') + ')'
          : '') +
        (this.typedRecords
          ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
          : '') + ' LIMIT 1',
      [...key, ...allowedDirtyKeys.flatMap((allowedKey) => [...allowedKey])],
    );
    if (dirty.rows.length) {
      throw catalogError(
        'INVALID_OPERATION',
        'Could not verify existing table locations',
      );
    }
  }

  protected async lockTableLocationPath(
    client: PostgreSQLQueries,
    tableLocation: string,
  ): Promise<void> {
    await this.lockTableLocationPaths(client, [tableLocation]);
  }

  private async lockTableLocationPaths(
    client: PostgreSQLQueries,
    locations: readonly string[],
  ): Promise<void> {
    const locks = new Map<string, boolean>();
    for (const location of locations) {
      const prefixes = tableLocationAdvisoryLockKeys(location);
      if (!prefixes) {
        await client.query(
          'LOCK TABLE iceberg_catalog_table_locations IN SHARE ROW EXCLUSIVE ' +
            'MODE',
        );
        return;
      }
      for (const prefix of prefixes) {
        locks.set(
          prefix.key,
          (locks.get(prefix.key) ?? false) || prefix.isRoot,
        );
      }
    }
    if (!locks.size) {
      await client.query(
        'LOCK TABLE iceberg_catalog_table_locations IN SHARE ROW EXCLUSIVE ' +
          'MODE',
      );
      return;
    }
    const ordered = [...locks].sort(([left], [right]) =>
      left.length - right.length || left.localeCompare(right)
    );
    const lockSteps: string[] = [];
    const prefixes: string[] = [];
    for (const [prefix, isRoot] of ordered) {
      const index = lockSteps.length;
      const previous = index ? ` FROM location_lock_${index - 1}` : '';
      const lock = isRoot
        ? 'pg_advisory_xact_lock'
        : 'pg_advisory_xact_lock_shared';
      lockSteps.push(
        `location_lock_${index} AS (` +
          `SELECT ${lock}(` +
          "hashtext('Iceberg catalog table locations'), " +
          `hashtext(current_schema() || ':' || $${index + 1}))` +
          ` AS acquired${previous})`,
      );
      prefixes.push(prefix);
    }
    await client.query(
      `WITH ${lockSteps.join(', ')} ` +
        `SELECT count(*) FROM location_lock_${lockSteps.length - 1}`,
      prefixes,
    );
  }

  private async assertNoTableLocationOverlap(
    client: PostgreSQLQueries,
    key: TableKey,
    metadataLocation: string,
    tableLocation: string,
    tableUuid?: string,
    allowPrefixLookup = true,
    checkDirtyWithPrefixLookup = false,
  ): Promise<void> {
    const existingTableUuid = tableUuid ??
      (await readTableMetadata(this.io, metadataLocation))['table-uuid'];
    const prefixes = allowPrefixLookup
      ? tableLocationOverlapPrefixHashes(tableLocation)
      : undefined;
    let existing: { rows: Record<string, unknown>[] };
    if (prefixes) {
      const unverified = checkDirtyWithPrefixLookup
        ? 'unverified AS (' +
          'SELECT 1 FROM iceberg_catalog_table_location_dirty AS dirty ' +
          'JOIN iceberg_tables AS t ON t.catalog_name = dirty.catalog_name ' +
          'AND t.table_namespace = dirty.table_namespace AND ' +
          't.table_name = dirty.table_name WHERE NOT (' +
          'dirty.catalog_name = $3 AND dirty.table_namespace = $4 AND ' +
          'dirty.table_name = $5)' +
          (this.typedRecords
            ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
            : '') + ' LIMIT 1), '
        : '';
      const status = checkDirtyWithPrefixLookup
        ? ', status AS (' +
          'SELECT EXISTS (SELECT 1 FROM unverified) AS unverified' +
          ') SELECT status.unverified, indexed_locations.* FROM status ' +
          'LEFT JOIN indexed_locations ON NOT status.unverified'
        : ' SELECT indexed_locations.* FROM indexed_locations';
      const { rows } = await client.query(
        'WITH ' + unverified + 'candidate_keys AS (' +
          'SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
            'prefixes.table_name FROM unnest($1::text[]) ' +
            'AS lookup(prefix_hash) JOIN ' +
            'iceberg_catalog_table_location_prefixes AS prefixes ON ' +
            'prefixes.prefix_hash = lookup.prefix_hash AND ' +
            'prefixes.is_table_root = TRUE UNION ' +
          'SELECT prefixes.catalog_name, prefixes.table_namespace, ' +
            'prefixes.table_name FROM unnest($2::text[]) ' +
            'AS lookup(prefix_hash) JOIN ' +
            'iceberg_catalog_table_location_prefixes AS prefixes ON ' +
            'prefixes.prefix_hash = lookup.prefix_hash' +
        '), indexed_locations AS (' + indexedTableLocationSelect + ')' +
          status,
        [prefixes.all, prefixes.roots, ...key],
      );
      if (checkDirtyWithPrefixLookup && rows[0]?.unverified === true) {
        throw catalogError(
          'INVALID_OPERATION',
          'Could not verify existing table locations',
        );
      }
      existing = {
        rows: checkDirtyWithPrefixLookup
          ? rows.filter((row) => typeof row.catalog_name === 'string')
          : rows,
      };
    } else {
      existing = await client.query(
        'SELECT catalog_name, table_namespace, table_name, ' +
          'metadata_location, table_location ' +
          'FROM iceberg_catalog_table_locations WHERE ' +
          'NOT (catalog_name = $1 AND table_namespace = $2 AND ' +
          'table_name = $3)',
        key,
      );
    }
    for (const row of existing.rows) {
      if (await this.isSharedTableLocation(key, existingTableUuid, row)) {
        continue;
      }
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
  }

  protected async isSharedTableLocation(
    key: TableKey,
    tableUuid: string | undefined,
    row: Record<string, unknown>,
  ): Promise<boolean> {
    if (
      tableUuid === undefined || row.catalog_name === key[0] ||
      row.table_namespace !== key[1] || row.table_name !== key[2] ||
      typeof row.metadata_location !== 'string'
    ) {
      return false;
    }
    try {
      const metadata = await readTableMetadata(this.io, row.metadata_location);
      return metadata['table-uuid'] === tableUuid;
    } catch {
      return false;
    }
  }

  private async checkTableLocationReservations(
    client: PostgreSQLQueries,
    key: TableKey,
    tableLocation: string,
    requireReservation: boolean,
    isNewTable: boolean,
  ): Promise<boolean> {
    const now = Date.now();
    const matching = await client.query(
      'SELECT table_location FROM ' +
        'iceberg_catalog_table_location_reservations WHERE ' +
        tableKey + ' AND expires_at_ms > $4 FOR UPDATE',
      [...key, now],
    );
    const hasReservation = matching.rows[0]?.table_location === tableLocation;
    if (requireReservation && !hasReservation) {
      throw catalogCommitConflictError(
        'Staged table location reservation is missing or expired',
      );
    }
    if (isNewTable && matching.rows.length && !requireReservation) {
      throw catalogCommitConflictError(
        'A staged table creation is already active', 'CATALOG_ALREADY_EXISTS',
      );
    }
    const reserved = await client.query(
      'SELECT table_location FROM ' +
        'iceberg_catalog_table_location_reservations WHERE ' +
        'expires_at_ms > $1 AND NOT (' +
        'catalog_name = $2 AND table_namespace = $3 AND table_name = $4)',
      [now, ...key],
    );
    for (const row of reserved.rows) {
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

  protected async deleteTableLocation(
    client: PostgreSQLQueries,
    key: TableKey,
    pointer?: { expectedMetadataLocation?: string },
  ): Promise<boolean | undefined> {
    const pointerCte = pointer === undefined
      ? ''
      : 'deleted_pointer AS (DELETE FROM iceberg_tables WHERE ' +
        tableKey +
        (pointer.expectedMetadataLocation === undefined
          ? ''
          : ' AND metadata_location = $4') +
        this.objectFilter('table') + ' RETURNING 1), ';
    const pointerGuard = pointer === undefined
      ? ''
      : ' AND EXISTS (SELECT 1 FROM deleted_pointer)';
    const values = pointer === undefined
      ? key
      : [
        ...key,
        ...(pointer.expectedMetadataLocation === undefined
          ? []
          : [pointer.expectedMetadataLocation]),
      ];
    const selected = [
      ...(pointer === undefined
        ? []
        : ['EXISTS (SELECT 1 FROM deleted_pointer) AS pointer_deleted']),
      '(SELECT count(*) FROM deleted_metadata_prefixes) + ' +
        '(SELECT count(*) FROM deleted_location_prefixes) + ' +
        '(SELECT count(*) FROM deleted_locations) + ' +
        '(SELECT count(*) FROM deleted_dirty_locations) AS deleted',
    ].join(', ');
    const { rows } = await client.query(
      'WITH ' + pointerCte +
        'deleted_metadata_prefixes AS (' +
        'DELETE FROM iceberg_catalog_table_metadata_prefixes WHERE ' +
        tableKey + pointerGuard + ' RETURNING 1), ' +
        'deleted_location_prefixes AS (' +
        'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
        tableKey + pointerGuard + ' RETURNING 1), ' +
        'deleted_locations AS (' +
        'DELETE FROM iceberg_catalog_table_locations WHERE ' +
        tableKey + pointerGuard + ' RETURNING 1), ' +
        'deleted_dirty_locations AS (' +
        'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
        tableKey + pointerGuard + ' RETURNING 1) ' +
        'SELECT ' + selected,
      values,
    );
    return pointer === undefined
      ? undefined
      : rows[0]?.pointer_deleted === true;
  }
}
