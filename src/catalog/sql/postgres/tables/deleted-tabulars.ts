import { randomUUID } from 'node:crypto';
import { catalogCommitConflictError, catalogError } from '../../../errors.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import { string } from '../../../../metadata/index.js';
import type {
  CatalogTabularType,
  DeletedCatalogTabular,
  DeletedCatalogTabularPage,
  DeletedCatalogTabularPurgeResult,
  TableIdentifier,
} from '../../../types.js';
import {
  deletedTabularRecord,
  deletedTabularCursor,
  deletedTabularPage,
  deletedTabularTimestamp,
  deletionTimes,
  deletedTabularNamespace,
  tabularType,
  validateDeletedTabularPageOptions,
} from '../../catalog/deleted-tabulars.js';
import type {
  DeletedTabularPageOptions,
} from '../../catalog/deleted-tabulars.js';
import { tableLocationPrefixHashes } from '../../locations/location.js';
import { purgeMetastoreTable } from '../../maintenance/purge.js';
import { defaultTaskAttempts } from '../../tasks/index.js';
import {
  cancelScheduledPurge,
  listDeletedTabularsOverlappingLocations,
} from './deleted-tabulars-helpers.js';
import type { purgeMetadataReferences } from '../../maintenance/purge.js';
import {
  tableKey,
  transaction,
  type PostgreSQLQueries,
  type TableKey,
} from '../database.js';
import { PostgreSQLCatalogLocationReservations } from
  '../locations/reservations.js';

const purgeLeaseMs = 30 * 60 * 1000;

function purgeAliasCandidate(
  column: 'metadata_location' | 'previous_metadata_location',
): string {
  // Cloud aliases preserve the literal object path. Local symlinks and hard
  // links can have unrelated names, so only restrict their location syntax.
  return `(
    ($2::boolean AND (
      lower(left(${column}, 5)) = 'file:' OR
      left(${column}, 1) IN ('/', chr(92)) OR
      substr(${column}, 2, 2) IN (':/', ':' || chr(92))
    )) OR EXISTS (
      SELECT 1 FROM unnest($1::text[]) AS candidate(path)
      WHERE strpos(${column}, candidate.path) > 0
    )
  )`;
}

export async function hasSharedPurgeMetadata(
  client: PostgreSQLQueries,
  references: ReturnType<typeof purgeMetadataReferences>,
  excludeDeletedId?: string,
): Promise<boolean> {
  const exactLocations = [
    ...new Set([
      ...references.locations,
      ...(references.remoteAliases ?? []),
    ]),
  ];
  const exact = await client.query(
    'SELECT 1 FROM iceberg_tables WHERE metadata_location = ANY($1) ' +
      'OR previous_metadata_location = ANY($1) UNION ALL ' +
      'SELECT 1 FROM iceberg_catalog_deleted_tabulars WHERE ' +
      'deleted_id IS DISTINCT FROM $2 AND ' +
      '(metadata_location = ANY($1) OR ' +
      'previous_metadata_location = ANY($1)) LIMIT 1',
    [exactLocations, excludeDeletedId ?? null],
  );
  if (exact.rows.length) {
    return true;
  }
  if (!references.checkLocal && references.remoteAliasesComplete === true) {
    return false;
  }
  if (!references.checkLocal && !references.remotePaths.length) {
    return false;
  }

  await client.query(
    'DECLARE iceberg_purge_pointers NO SCROLL CURSOR FOR ' +
      'SELECT metadata_location, previous_metadata_location ' +
      'FROM iceberg_tables WHERE ' + purgeAliasCandidate('metadata_location') +
      ' OR ' + purgeAliasCandidate('previous_metadata_location') +
      ' UNION ALL SELECT metadata_location, previous_metadata_location ' +
      'FROM iceberg_catalog_deleted_tabulars WHERE ' +
      '($3::text IS NULL OR deleted_id <> $3) AND (' +
      purgeAliasCandidate('metadata_location') + ' OR ' +
      purgeAliasCandidate('previous_metadata_location') + ')',
    [references.remotePaths, references.checkLocal, excludeDeletedId ?? null],
  );
  let batchSize = 128;
  for (;;) {
    const { rows } = await client.query(
      `FETCH FORWARD ${batchSize} FROM iceberg_purge_pointers`,
    );
    if (references.shares(rows)) {
      return true;
    }
    if (rows.length < batchSize) {
      return false;
    }
    batchSize = 2048;
  }
}

export class PostgreSQLCatalogDeletedTabulars
  extends PostgreSQLCatalogLocationReservations
{
  async softDeleteTabular(
    id: TableIdentifier,
    type: CatalogTabularType,
    expiresAt: number,
    deletedAt = Date.now(),
    location?: string,
  ): Promise<DeletedCatalogTabular | undefined> {
    const normalizedType = tabularType(type);
    if (normalizedType === 'view') {
      await this.requireViewSupport();
    }
    const times = deletionTimes(expiresAt, deletedAt);
    const key = this.key(id);
    return this.changeNamespace([key[1]], async (client) => {
      const removed = await client.query(
        'DELETE FROM iceberg_tables WHERE ' +
          tableKey +
          this.objectFilter(normalizedType) +
          ' RETURNING metadata_location, previous_metadata_location',
        key,
      );
      if (!removed.rowCount) {
        return;
      }
      const metadataLocation = string(
        removed.rows[0]?.metadata_location,
        'metadata location',
      );
      const deletedId = randomUUID();
      const inserted = await client.query(
        'INSERT INTO iceberg_catalog_deleted_tabulars (' +
          'deleted_id, catalog_name, table_namespace, table_name, ' +
          'namespace_json, object_type, metadata_location, table_location, ' +
          'previous_metadata_location, deleted_at_ms, expires_at_ms) ' +
          'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ' +
          'ON CONFLICT (catalog_name, table_namespace, table_name) DO NOTHING',
        [
          deletedId,
          ...key,
          JSON.stringify(id.namespace),
          normalizedType.toUpperCase(),
          metadataLocation,
          location ?? null,
          removed.rows[0]?.previous_metadata_location ?? null,
          times.deletedAt,
          times.expiresAt,
        ],
      );
      if (!inserted.rowCount) {
        throw catalogCommitConflictError(
          'A deleted catalog object already uses ' + key.slice(1).join('.'),
          'CATALOG_ALREADY_EXISTS',
        );
      }
      if (
        location !== undefined &&
        !tableLocationPrefixHashes(location)
      ) {
        await client.query(
          'INSERT INTO iceberg_catalog_table_location_dirty (' +
            'catalog_name, table_namespace, table_name) ' +
            'VALUES ($1, $2, $3) ON CONFLICT DO NOTHING',
          key,
        );
      }
      await client.query(
        'INSERT INTO iceberg_catalog_tasks (' +
          'task_id, catalog_name, task_type, task_status, payload_json, ' +
          'attempts, max_attempts, available_at_ms, created_at_ms, ' +
          'updated_at_ms, dedupe_key) ' +
          'VALUES ($1, $2, \'deleted-tabular.purge-expired\', \'queued\', ' +
          '\'{"limit":100}\', 0, $3, $4, $5, $5, $6)',
        [
          randomUUID(),
          this.name,
          defaultTaskAttempts,
          times.expiresAt,
          times.deletedAt,
          'deleted-tabular-purge:' + deletedId,
        ],
      );
      return deletedTabularRecord({
        id: deletedId,
        type: normalizedType,
        identifier: id,
        ...(location !== undefined && { location }),
        metadataLocation,
        deletedAt: times.deletedAt,
        expiresAt: times.expiresAt,
      });
    });
  }

  async listDeletedTabularsPage(
    options: DeletedTabularPageOptions,
  ): Promise<DeletedCatalogTabularPage> {
    validateDeletedTabularPageOptions(options);
    const after = deletedTabularCursor(options) ?? '';
    const { rows } = await this.pool.query(
      'SELECT deleted_id, namespace_json, table_name, object_type, ' +
        'metadata_location, table_location, deleted_at_ms, ' +
        'expires_at_ms FROM ' +
        'iceberg_catalog_deleted_tabulars WHERE catalog_name = $1 AND ' +
        'deleted_id > $2 ORDER BY deleted_id LIMIT $3',
      [options.catalogName, after, options.pageSize + 1],
    );
    return deletedTabularPage(rows, options);
  }

  listDeletedTabularsOverlappingLocations(options: {
    locations: readonly string[];
    signal?: AbortSignal;
  }): Promise<readonly DeletedCatalogTabular[] | undefined> {
    return listDeletedTabularsOverlappingLocations(
      this.pool,
      this.name,
      options,
    );
  }

  async restoreDeletedTabular(
    deletedId: string,
    now = Date.now(),
  ): Promise<boolean> {
    const { rows } = await this.pool.query(
      'SELECT deleted_id, namespace_json, table_name, object_type, ' +
        'metadata_location, previous_metadata_location, ' +
        'expires_at_ms, purge_started FROM ' +
        'iceberg_catalog_deleted_tabulars WHERE catalog_name = $1 AND ' +
        'deleted_id = $2',
      [this.name, deletedId],
    );
    const row = rows[0];
    if (!row) {
      return false;
    }
    const type = tabularType(
      typeof row.object_type === 'string'
        ? row.object_type.toLowerCase()
        : row.object_type,
    );
    if (type === 'view') {
      await this.requireViewSupport();
    }
    const expiresAt = deletedTabularTimestamp(
      row.expires_at_ms, 'expiration time',
    );
    if (!Number.isSafeInteger(now) || now < 0) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid restore time');
    }
    if (now >= expiresAt) {
      throw catalogError(
        'CATALOG_NOT_FOUND', 'Deleted catalog object has expired',
      );
    }
    if (row.purge_started === true) {
      throw catalogError(
        'INVALID_OPERATION', 'Deleted catalog object is being purged',
      );
    }
    const metadataLocation = string(
      row.metadata_location,
      'deleted object metadata location',
    );
    const identifier = {
      namespace: deletedTabularNamespace(row.namespace_json),
      name: string(row.table_name, 'deleted object name'),
    };
    const key = this.key(identifier);
    const previousMetadataLocation = row.previous_metadata_location;
    if (
      previousMetadataLocation !== null &&
      typeof previousMetadataLocation !== 'string'
    ) {
      throw catalogError(
        'INVALID_METADATA', 'Invalid previous deleted object metadata location',
      );
    }
    const tableMetadata = type === 'table'
      ? await readTableMetadata(this.io, metadataLocation)
      : undefined;
    if (type === 'view') {
      await this.readViewMetadataForRestore(metadataLocation);
    }
    return this.changeNamespace([key[1]], async (client) => {
      const current = await client.query(
        'SELECT expires_at_ms, purge_started FROM ' +
          'iceberg_catalog_deleted_tabulars WHERE catalog_name = $1 AND ' +
          'deleted_id = $2 FOR UPDATE',
        [this.name, deletedId],
      );
      const currentRow = current.rows[0];
      if (!currentRow) {
        return false;
      }
      if (
        currentRow.purge_started === true ||
        Math.max(now, Date.now()) >=
          deletedTabularTimestamp(
            currentRow.expires_at_ms, 'expiration time',
          )
      ) {
        throw catalogError(
          'INVALID_OPERATION', 'Deleted catalog object is no longer restorable',
        );
      }
      await this.restoreDeletedPointers(
        client,
        deletedId,
        type,
        key,
        metadataLocation,
        previousMetadataLocation,
        tableMetadata?.location,
      );
      return true;
    });
  }

  private async restoreDeletedPointers(
    client: PostgreSQLQueries,
    deletedId: string,
    type: CatalogTabularType,
    key: TableKey,
    metadataLocation: string,
    previousMetadataLocation: unknown,
    tableLocation?: string,
  ): Promise<void> {
    await client.query(
      'DELETE FROM iceberg_catalog_deleted_tabulars ' +
        'WHERE catalog_name = $1 AND deleted_id = $2',
      [this.name, deletedId],
    );
    const typed = this.typedRecords;
    const restored = await client.query(
      'INSERT INTO iceberg_tables ' +
        '(catalog_name, table_namespace, table_name, metadata_location, ' +
        'previous_metadata_location' +
        (typed
          ? ', iceberg_type) VALUES ($1, $2, $3, $4, $5, $6)'
          : ') VALUES ($1, $2, $3, $4, $5)') +
        ' ON CONFLICT (catalog_name, table_namespace, table_name) DO NOTHING',
      typed
        ? [
          ...key,
          metadataLocation,
          previousMetadataLocation,
          type.toUpperCase(),
        ]
        : [...key, metadataLocation, previousMetadataLocation],
    );
    if (!restored.rowCount) {
      throw catalogCommitConflictError(
        'A table or view already uses ' + key.slice(1).join('.'),
        'CATALOG_ALREADY_EXISTS',
      );
    }
    await cancelScheduledPurge(client, this.name, deletedId, Date.now());
    if (type === 'table' && tableLocation) {
      await this.writeTableLocation(
        client, key, metadataLocation, tableLocation, false, false, true,
      );
    }
  }

  private async readViewMetadataForRestore(location: string): Promise<void> {
    const { readMetastoreViewMetadata } =
      await import('../../catalog/metadata.js');
    await readMetastoreViewMetadata(this.io, location, this.warehouse);
  }

  async purgeExpiredDeletedTabulars(
    limit = 100,
    now = Date.now(),
  ): Promise<DeletedCatalogTabularPurgeResult> {
    if (
      !Number.isSafeInteger(limit) || limit < 1 || limit > 1000 ||
      !Number.isSafeInteger(now) || now < 0
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid deleted tabular cleanup request',
      );
    }
    const claimCutoff = Date.now() - purgeLeaseMs;
    const { rows } = await this.pool.query(
      'SELECT deleted_id, namespace_json, table_name, object_type, ' +
        'metadata_location ' +
        'FROM iceberg_catalog_deleted_tabulars WHERE catalog_name = $1 AND ' +
        'expires_at_ms <= $2 AND (object_type = \'VIEW\' OR ' +
        'purge_started = FALSE OR purge_started_at_ms IS NULL OR ' +
        'purge_started_at_ms <= $3) ' +
        'ORDER BY expires_at_ms, deleted_id LIMIT $4',
      [this.name, now, claimCutoff, limit],
    );
    const result: DeletedCatalogTabularPurgeResult = { purged: 0, failed: 0 };
    for (const row of rows) {
      const deletedId = string(row.deleted_id, 'deleted object ID');
      const type = tabularType(
        typeof row.object_type === 'string'
          ? row.object_type.toLowerCase()
          : row.object_type,
      );
      if (type === 'view') {
        const removed = await this.pool.query(
          'DELETE FROM iceberg_catalog_deleted_tabulars WHERE ' +
            'catalog_name = $1 AND deleted_id = $2 AND expires_at_ms <= $3',
          [this.name, deletedId, now],
        );
        if (removed.rowCount) {
          result.purged++;
        }
        continue;
      }
      const metadataLocation = string(
        row.metadata_location,
        'deleted object metadata location',
      );
      const claimTime = Date.now();
      const claimed = await this.pool.query(
        'UPDATE iceberg_catalog_deleted_tabulars SET purge_started = TRUE, ' +
          'purge_started_at_ms = $1 WHERE catalog_name = $2 AND ' +
          'deleted_id = $3 AND expires_at_ms <= $4 AND ' +
          '(purge_started = FALSE OR purge_started_at_ms IS NULL OR ' +
          'purge_started_at_ms <= $5)',
        [claimTime, this.name, deletedId, now, claimTime - purgeLeaseMs],
      );
      if (!claimed.rowCount) {
        continue;
      }
      const identifier = {
        namespace: deletedTabularNamespace(row.namespace_json),
        name: string(row.table_name, 'deleted table name'),
      };
      try {
        const key = this.key(identifier);
        await purgeMetastoreTable(
          this.io,
          metadataLocation,
          { purge: true },
          (references) => transaction(this.pool, async (client) =>
            references
              ? hasSharedPurgeMetadata(client, references(), deletedId)
              : false
          ),
          {
            warehouse: this.warehouse,
            finish: (filesRemoved) => this.removePurgedTabular(deletedId, {
              ...identifier,
            }, filesRemoved),
            assertNoReservedLocationOverlap: (locations) =>
              this.assertNoOverlappingReservedLocations(
                key,
                undefined,
                locations,
              ),
          },
        );
        result.purged++;
      } catch {
        result.failed++;
        await this.pool.query(
          'UPDATE iceberg_catalog_deleted_tabulars SET ' +
            'purge_started_at_ms = $1 WHERE catalog_name = $2 AND ' +
            'deleted_id = $3 AND purge_started_at_ms = $4',
          [claimTime - purgeLeaseMs, this.name, deletedId, claimTime],
        );
      }
    }
    return result;
  }

  private async removePurgedTabular(
    deletedId: string,
    identifier: TableIdentifier,
    filesRemoved: boolean,
  ): Promise<void> {
    await transaction(this.pool, async (client) => {
      if (filesRemoved) {
        await this.deleteTableLocation(client, this.key(identifier));
      }
      await client.query(
        'DELETE FROM iceberg_catalog_deleted_tabulars ' +
          'WHERE catalog_name = $1 ' +
          'AND deleted_id = $2 AND purge_started = TRUE',
        [this.name, deletedId],
      );
    });
  }
}
