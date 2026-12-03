import { catalogCommitConflictError, catalogError } from '../../../errors.js';
import {
  parseMetadata,
  stringifyIcebergJson,
} from '../../../../metadata/index.js';
import type { TableMetadata } from '../../../../metadata/types.js';
import type { TableIdentifier } from '../../../types.js';
import {
  assertLocationWithinRoot,
  locationsOverlap,
  stagedTableLocationReservationLifetimeMs,
} from '../../locations/location.js';
import { tableKey, transaction } from '../database.js';
import type { PostgreSQLQueries, TableKey } from '../database.js';
import { PostgreSQLCatalogTableTransactions } from '../tables/transactions.js';

function assertNoOverlap(
  location: string,
  rows: readonly Record<string, unknown>[],
): void {
  for (const row of rows) {
    if (
      typeof row.table_location !== 'string' ||
      locationsOverlap(location, row.table_location)
    ) {
      throw catalogCommitConflictError(
        'Table locations must not overlap', 'CATALOG_ALREADY_EXISTS',
      );
    }
  }
}

export class PostgreSQLCatalogLocationReservations
  extends PostgreSQLCatalogTableTransactions
{
  async reserveTableLocation(
    id: TableIdentifier,
    metadata: TableMetadata,
  ): Promise<void> {
    const key = this.key(id);
    const location = metadata.location;
    const metadataJson = stringifyIcebergJson(metadata);
    assertLocationWithinRoot(this.warehouse, location);
    await transaction(this.pool, async (client) => {
      await this.lockTableLocationPath(client, location);
      const now = Date.now();
      await client.query(
        'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
          'expires_at_ms <= $1',
        [now],
      );
      if (this.strictNamespaces) {
        await this.requireNamespace(client, key[1]);
      }
      await this.assertReservationKeyAvailable(client, key, now);
      await this.assertLocationAvailable(client, key, location, now);
      await client.query(
        'INSERT INTO iceberg_catalog_table_location_reservations (' +
          'catalog_name, table_namespace, table_name, table_location, ' +
          'metadata_json, expires_at_ms) VALUES ($1, $2, $3, $4, $5, $6)',
        [
          ...key,
          location,
          metadataJson,
          now + stagedTableLocationReservationLifetimeMs,
        ],
      );
    });
  }

  async releaseTableLocationReservation(
    id: TableIdentifier,
    location: string,
  ): Promise<void> {
    await transaction(this.pool, async (client) => {
      await this.lockTableLocationPath(client, location);
      await client.query(
        'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
          tableKey + ' AND table_location = $4',
        [...this.key(id), location],
      );
    });
  }

  async loadStagedTableMetadata(
    id: TableIdentifier,
  ): Promise<TableMetadata | undefined> {
    const { rows } = await this.pool.query(
      'SELECT metadata_json FROM ' +
        'iceberg_catalog_table_location_reservations WHERE ' +
        tableKey + ' AND expires_at_ms > $4',
      [...this.key(id), Date.now()],
    );
    const metadataJson = rows[0]?.metadata_json;
    if (metadataJson === undefined) {
      return;
    }
    if (typeof metadataJson !== 'string') {
      throw catalogError(
        'INVALID_METADATA', 'Invalid staged table metadata',
      );
    }
    return parseMetadata(metadataJson);
  }

  private async assertReservationKeyAvailable(
    client: PostgreSQLQueries,
    key: TableKey,
    now: number,
  ): Promise<void> {
    const occupied = await client.query(
      'SELECT 1 FROM iceberg_tables WHERE ' + tableKey + ' UNION ALL ' +
        'SELECT 1 FROM iceberg_catalog_deleted_tabulars WHERE ' +
        tableKey + ' LIMIT 1',
      key,
    );
    if (occupied.rows.length) {
      throw catalogCommitConflictError(
        'A table or view already exists', 'CATALOG_ALREADY_EXISTS',
      );
    }
    const pending = await client.query(
      'SELECT 1 FROM iceberg_catalog_table_location_reservations WHERE ' +
        tableKey + ' AND expires_at_ms > $4',
      [...key, now],
    );
    if (pending.rows.length) {
      throw catalogCommitConflictError(
        'A staged table creation is already active', 'CATALOG_ALREADY_EXISTS',
      );
    }
  }

  private async assertLocationAvailable(
    client: PostgreSQLQueries,
    key: TableKey,
    location: string,
    now: number,
  ): Promise<void> {
    const dirty = await client.query(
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
        'INVALID_OPERATION', 'Could not verify existing table locations',
      );
    }
    const existing = await client.query(
      'SELECT table_location FROM iceberg_catalog_table_locations WHERE ' +
        'NOT (catalog_name = $1 AND table_namespace = $2 AND table_name = $3)',
      key,
    );
    assertNoOverlap(location, existing.rows);
    const reservations = await client.query(
      'SELECT table_location FROM ' +
        'iceberg_catalog_table_location_reservations WHERE ' +
        'expires_at_ms > $1 AND NOT (' +
        'catalog_name = $2 AND table_namespace = $3 AND table_name = $4)',
      [now, ...key],
    );
    assertNoOverlap(location, reservations.rows);
  }
}
