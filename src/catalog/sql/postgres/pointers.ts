import {
  catalogLocalCommitUnknownError,
  catalogCommitConflictError,
  catalogError,
} from '../../errors.js';
import {
  LocalCommitUnknownError,
} from '../../../table/local/metadata.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import {
  checkCommitStatus,
} from '../../../commit/status.js';
import type { CommitStatusPolicy } from '../../../commit/status.js';
import { parseMetadata, string } from '../../../metadata/index.js';
import type { TableMetadata } from '../../../metadata/index.js';
import {
  readMetastorePointer,
  metastoreMetadataVersion,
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
  isLocationWithinRoot,
  locationsOverlap,
  tableLocationAdvisoryLockKeys,
  tableLocationOverlapPrefixHashes,
  tableLocationPrefixHashes,
} from '../location.js';
import type {
  LocalTableVersion,
} from '../../../table/local-table.js';

import type {
  TableIdentifier,
} from '../../types.js';

import {
  tableKey,
  objectRelation,
  assertPostgresCleanupClaims,
  postgresCleanupQueue,
  queuePostgresMetadataCleanup,
} from './common.js';
import type {
  TableKey, CatalogObjectKind, PostgreSQLQueries,
} from './common.js';
import { PostgreSQLCatalogNamespaces } from './namespaces.js';

export class PostgreSQLCatalogPointers extends PostgreSQLCatalogNamespaces {
  protected managesMetadataCleanup = false;
  protected automaticallyDrainsMetadataCleanup = false;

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
      postgresCleanupQueue(this.pool, this.name), this.io, options,
    );
  }

  protected async assertCleanupReferences(
    client: PostgreSQLQueries,
    locations: string[],
    state?: TableMetadata,
  ): Promise<void> {
    await assertPostgresCleanupClaims(
      client, metadataReferences(locations, state),
    );
  }

  protected async enqueueMetadataCleanup(
    client: PostgreSQLQueries,
    changes: readonly MetadataHistoryChange[],
  ): Promise<void> {
    await queuePostgresMetadataCleanup(
      client, metadataCleanupCandidates(this.name, changes),
    );
  }

  protected async pointer(
    key: TableKey,
    kind: CatalogObjectKind,
  ): Promise<string | undefined> {
    if (kind === 'function' && !(await this.hasFunctionRelation(this.pool))) {
      return;
    }
    const { rows } = await this.pool.query(
      `SELECT metadata_location FROM ${objectRelation(kind)} WHERE ` +
        tableKey +
        this.objectFilter(kind),
      key,
    );
    const [row] = rows;
    if (!row) {
      return;
    }
    const location = string(row.metadata_location, 'metadata location');
    if (!location) {
      throw catalogError(
        'INVALID_METADATA',
        'Empty PostgreSQL catalog metadata pointer',
      );
    }
    return location;
  }

  protected async publishedMetadata(
    key: TableKey,
    kind: CatalogObjectKind,
    location: string,
  ): Promise<true | undefined> {
    const { rows } = await this.pool.query(
      `SELECT metadata_location, previous_metadata_location FROM ${
        objectRelation(kind)} WHERE ` +
        tableKey +
        this.objectFilter(kind),
      key,
    );
    const [row] = rows;
    if (!row) {
      return;
    }
    if (
      row.metadata_location === location ||
      row.previous_metadata_location === location
    ) {
      return true;
    }
    if (kind === 'table') {
      const current = parseMetadata(
        await this.io.read(string(row.metadata_location, 'metadata location')),
      );
      if (
        current['metadata-log']?.some(
          (entry) => entry['metadata-file'] === location,
        )
      ) {
        return true;
      }
    }
  }

  protected async confirmPublication(
    key: TableKey,
    kind: CatalogObjectKind,
    location: string,
    policy: CommitStatusPolicy,
    publish: () => Promise<void>,
  ): Promise<void> {
    try {
      await publish();
    } catch (error) {
      if (!(error instanceof LocalCommitUnknownError)) {
        throw error;
      }
      const status = await checkCommitStatus(policy, () =>
        this.publishedMetadata(key, kind, location),
      );
      if (!('value' in status)) {
        throw error;
      }
    }
  }

  async tableExists(id: TableIdentifier): Promise<boolean> {
    return (await this.pointer(this.key(id), 'table')) !== undefined;
  }

  async viewExists(id: TableIdentifier): Promise<boolean> {
    await this.requireViewSupport();
    return (await this.pointer(this.key(id), 'view')) !== undefined;
  }

  protected async readMetadata<T>(
    key: TableKey,
    kind: CatalogObjectKind,
    read: (io: FileIO, location: string) => Promise<T>,
  ): Promise<{ metadata: T; metadataLocation: string }> {
    return readMetastorePointer(
      await this.pointer(key, kind),
      () => this.pointer(key, kind),
      (location) => read(this.io, location),
      'No such PostgreSQL ' + kind + ' ' + key.slice(1).join('.'),
    );
  }

  protected async loadVersion(key: TableKey): Promise<LocalTableVersion> {
    const { metadata: state, metadataLocation: location } =
      await this.readMetadata(key, 'table', readTableMetadata);
    return { state, location, version: metastoreMetadataVersion(location) };
  }

  protected async swapPointer(
    key: TableKey,
    kind: CatalogObjectKind,
    expected: string,
    location: string,
    client: PostgreSQLQueries = this.pool,
    tableLocation?: string,
  ): Promise<void> {
    let changed: number | null;
    try {
      ({ rowCount: changed } = await client.query(
        'UPDATE ' +
          `${objectRelation(kind)}` +
          ' SET metadata_location = $5, previous_metadata_location = $4 ' +
          'WHERE ' +
          tableKey +
          ' AND metadata_location = $4' +
          this.objectFilter(kind),
        [...key, expected, location],
      ));
    } catch (error) {
      if (client === this.pool) {
        throw catalogLocalCommitUnknownError(location, error);
      }
      throw error;
    }
    if (changed === 0) {
      throw catalogCommitConflictError(
        kind === 'view' ? 'View metadata changed during the commit' : undefined,
      );
    }
    if (changed !== 1) {
      throw catalogLocalCommitUnknownError(
        location,
        catalogError(
          'INTERNAL_ERROR',
          'Unexpected PostgreSQL update row count',
        ),
      );
    }
    if (kind === 'table' && tableLocation !== undefined) {
      await this.writeTableLocation(client, key, location, tableLocation);
    }
  }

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
  ): Promise<void> {
    assertLocationWithinRoot(this.warehouse, tableLocation);
    assertLocationWithinRoot(
      this.warehouse, metadataLocation, 'INVALID_METADATA',
    );
    await this.lockTableLocationPaths(
      client,
      isLocationWithinRoot(tableLocation, metadataLocation)
        ? [tableLocation]
        : [tableLocation, metadataLocation],
    );
    const hasReservation = await this.checkTableLocationReservations(
      client, key, tableLocation, requireReservation, isNewTable,
    );
    if (!allowDirty) {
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
    await this.assertNoTableLocationOverlap(
      client,
      key,
      metadataLocation,
      tableLocation,
      tableUuid,
      !allowDirty && allowedDirtyKeys.length === 0,
    );
    const { rows: current } = await client.query(
      'SELECT metadata_location, table_location FROM ' +
        'iceberg_catalog_table_locations WHERE ' + tableKey + ' FOR UPDATE',
      key,
    );
    const locationChanged = current[0]?.table_location !== tableLocation;
    const metadataLocationChanged =
      current[0]?.metadata_location !== metadataLocation;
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
        locks.set(prefix.key, (locks.get(prefix.key) ?? false) || prefix.isRoot);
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
    for (const [prefix, isRoot] of ordered) {
      const lock = isRoot
        ? 'pg_advisory_xact_lock'
        : 'pg_advisory_xact_lock_shared';
      await client.query(
        `SELECT ${lock}(hashtext('Iceberg catalog table locations'), ` +
          "hashtext(current_schema() || ':' || $1))",
        [prefix],
      );
    }
  }

  private async assertNoTableLocationOverlap(
    client: PostgreSQLQueries,
    key: TableKey,
    metadataLocation: string,
    tableLocation: string,
    tableUuid?: string,
    allowPrefixLookup = true,
  ): Promise<void> {
    const existingTableUuid = tableUuid ??
      (await readTableMetadata(this.io, metadataLocation))['table-uuid'];
    const prefixes = allowPrefixLookup
      ? tableLocationOverlapPrefixHashes(tableLocation)
      : undefined;
    let existing: { rows: Record<string, unknown>[] };
    if (prefixes) {
      existing = await client.query(
        'WITH candidate_keys AS (' +
          'SELECT catalog_name, table_namespace, table_name FROM ' +
            'iceberg_catalog_table_location_prefixes WHERE ' +
            'is_table_root = TRUE AND prefix_hash = ANY($1::text[]) UNION ' +
          'SELECT catalog_name, table_namespace, table_name FROM ' +
            'iceberg_catalog_table_location_prefixes WHERE ' +
            'prefix_hash = ANY($2::text[])' +
        ') SELECT locations.catalog_name, locations.table_namespace, ' +
          'locations.table_name, locations.metadata_location, ' +
          'locations.table_location FROM candidate_keys AS candidates ' +
          'JOIN iceberg_catalog_table_locations AS locations USING ' +
          '(catalog_name, table_namespace, table_name) WHERE NOT (' +
          'locations.catalog_name = $3 AND ' +
          'locations.table_namespace = $4 AND ' +
          'locations.table_name = $5)',
        [prefixes.all, prefixes.roots, ...key],
      );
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
  ): Promise<void> {
    await client.query(
      'DELETE FROM iceberg_catalog_table_metadata_prefixes WHERE ' + tableKey,
      key,
    );
    await client.query(
      'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
        tableKey,
      key,
    );
    await client.query(
      'DELETE FROM iceberg_catalog_table_locations WHERE ' +
        tableKey,
      key,
    );
    await client.query(
      'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' + tableKey,
      key,
    );
  }


















}
