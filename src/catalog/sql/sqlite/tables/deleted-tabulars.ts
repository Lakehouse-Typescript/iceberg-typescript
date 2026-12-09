import { restoredStorageApproval } from '../../locations/approved-storage.js';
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
import { readMetastoreViewMetadata } from '../../catalog/metadata.js';
import { purgeMetastoreTable } from '../../maintenance/purge.js';
import { isSameLocation } from '../../locations/location.js';
import { defaultTaskAttempts } from '../../tasks/index.js';
import { SQLiteCatalogLocationReservations } from
  '../locations/reservations.js';
import { removeSQLiteResourceGrants } from '../authorization/authorization.js';
import { authorizationResourceKey } from '../../../server/authorization.js';

const purgeLeaseMs = 30 * 60 * 1000;

export class SQLiteCatalogDeletedTabulars
  extends SQLiteCatalogLocationReservations
{
  softDeleteTabular(
    id: TableIdentifier,
    type: CatalogTabularType,
    expiresAt: number,
    deletedAt = Date.now(),
    location?: string,
    options: import('../../../types.js').CatalogOperationOptions = {},
  ): DeletedCatalogTabular | undefined {
    const normalizedType = tabularType(type);
    const times = deletionTimes(expiresAt, deletedAt);
    if (normalizedType === 'view' && !this.hasRecordType()) {
      throw catalogError(
        'UNSUPPORTED_FEATURE', 'SQLite catalog views require JDBC schema v1',
      );
    }
    const key = this.objectKey(id);
    return this.withTransaction(() => {
      const row = this.db
        .prepare(
          'SELECT metadata_location, previous_metadata_location ' +
            'FROM iceberg_tables WHERE ' +
            'catalog_name = ? AND table_namespace = ? AND table_name = ?' +
            this.objectFilter(normalizedType),
        )
        .get(...key);
      if (!row) {
        return;
      }
      const metadataLocation = string(
        row.metadata_location, 'SQLite catalog metadata pointer',
      );
      const previousMetadataLocation = row.previous_metadata_location;
      if (
        previousMetadataLocation !== null &&
        typeof previousMetadataLocation !== 'string'
      ) {
        throw catalogError(
          'INVALID_METADATA',
          'Invalid previous SQLite catalog metadata pointer',
        );
      }
      const approval = this.tableStorageApproval(key);
      const deletedId = randomUUID();
      const inserted = this.db
        .prepare(
          'INSERT INTO iceberg_catalog_deleted_tabulars (' +
            'deleted_id, catalog_name, table_namespace, table_name, ' +
            'namespace_json, object_type, metadata_location, table_location, ' +
            'previous_metadata_location, deleted_at_ms, expires_at_ms, ' +
            'approved_storage_location, approved_storage_uuid) ' +
            'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ' +
            'ON CONFLICT DO NOTHING',
        )
        .run(
          deletedId,
          ...key,
          JSON.stringify(id.namespace),
          normalizedType.toUpperCase(),
          metadataLocation,
          location ?? null,
          previousMetadataLocation ?? null,
          times.deletedAt,
          times.expiresAt,
          approval?.approved_storage_location ?? null,
          approval?.approved_storage_uuid ?? null,
        ).changes;
      if (inserted !== 1) {
        throw catalogCommitConflictError(
          'Could not record deleted catalog object ' +
            key.slice(1).join('.'),
          'CATALOG_ALREADY_EXISTS',
        );
      }
      this.db.prepare(
        'INSERT INTO iceberg_catalog_tasks (' +
          'task_id, catalog_name, task_type, task_status, payload_json, ' +
          'attempts, max_attempts, available_at_ms, created_at_ms, ' +
          'updated_at_ms, dedupe_key) ' +
          'VALUES (?, ?, \'deleted-tabular.purge-expired\', \'queued\', ' +
          '\'{"limit":100}\', 0, ?, ?, ?, ?, ?)',
      ).run(
        randomUUID(),
        this.name,
        defaultTaskAttempts,
        times.expiresAt,
        times.deletedAt,
        times.deletedAt,
        'deleted-tabular-purge:' + deletedId,
      );
      const removed = this.db
        .prepare(
          'DELETE FROM iceberg_tables WHERE catalog_name = ? AND ' +
            'table_namespace = ? AND table_name = ? AND metadata_location = ?' +
            this.objectFilter(normalizedType),
        )
        .run(...key, metadataLocation).changes;
      if (removed !== 1) {
        throw catalogCommitConflictError(
          'Catalog object changed during deletion',
        );
      }
      if (options.removeResourceGrants) {
        removeSQLiteResourceGrants(
          this.db,
          this.name,
          authorizationResourceKey({ type: normalizedType, identifier: id }),
        );
      }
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

  listDeletedTabularsPage(
    options: DeletedTabularPageOptions,
  ): DeletedCatalogTabularPage {
    validateDeletedTabularPageOptions(options);
    const after = deletedTabularCursor(options) ?? '';
    const rows = this.db
      .prepare(
        'SELECT deleted_id, namespace_json, table_name, object_type, ' +
          'metadata_location, table_location, deleted_at_ms, ' +
          'expires_at_ms FROM ' +
          'iceberg_catalog_deleted_tabulars WHERE catalog_name = ? AND ' +
          'deleted_id > ? ORDER BY deleted_id LIMIT ?',
      )
      .all(options.catalogName, after, options.pageSize + 1);
    return deletedTabularPage(rows, options);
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
    const rows = this.db
      .prepare(
        'SELECT deleted_id, namespace_json, table_name, object_type, ' +
          'metadata_location ' +
          'FROM iceberg_catalog_deleted_tabulars WHERE catalog_name = ? AND ' +
          'expires_at_ms <= ? AND (object_type = \'VIEW\' OR ' +
          'purge_started = 0 OR purge_started_at_ms IS NULL OR ' +
          'purge_started_at_ms <= ?) ' +
          'ORDER BY expires_at_ms, deleted_id LIMIT ?',
      )
      .all(this.name, now, claimCutoff, limit);
    const result: DeletedCatalogTabularPurgeResult = { purged: 0, failed: 0 };
    for (const row of rows) {
      const deletedId = string(row.deleted_id, 'deleted object ID');
      const type = tabularType(
        typeof row.object_type === 'string'
          ? row.object_type.toLowerCase()
          : row.object_type,
      );
      if (type === 'view') {
        const removed = this.withTransaction(() => this.db
          .prepare(
            'DELETE FROM iceberg_catalog_deleted_tabulars WHERE ' +
              'catalog_name = ? AND deleted_id = ? AND expires_at_ms <= ?',
          )
          .run(this.name, deletedId, now).changes);
        if (removed) {
          result.purged++;
        }
        continue;
      }
      const metadataLocation = string(
        row.metadata_location,
        'deleted object metadata location',
      );
      const claimTime = Date.now();
      const claimed = this.withTransaction(() => this.db
        .prepare(
          'UPDATE iceberg_catalog_deleted_tabulars SET purge_started = 1, ' +
            'purge_started_at_ms = ? WHERE catalog_name = ? AND ' +
            'deleted_id = ? AND expires_at_ms <= ? AND ' +
            '(purge_started = 0 OR purge_started_at_ms IS NULL OR ' +
            'purge_started_at_ms <= ?)',
        )
        .run(
          claimTime,
          this.name,
          deletedId,
          now,
          claimTime - purgeLeaseMs,
        ).changes);
      if (!claimed) {
        continue;
      }
      const identifier = {
        namespace: deletedTabularNamespace(row.namespace_json),
        name: string(row.table_name, 'deleted table name'),
      };
      try {
        const key = this.objectKey(identifier);
        await purgeMetastoreTable(
          this.io,
          metadataLocation,
          { purge: true },
          (references) => this.withTransaction(() => {
            if (!references) {
              return false;
            }
            const pointers = this.db
              .prepare(
                'SELECT metadata_location, previous_metadata_location ' +
                  'FROM iceberg_tables UNION ALL ' +
                  'SELECT metadata_location, previous_metadata_location ' +
                  'FROM iceberg_catalog_deleted_tabulars WHERE ' +
                  '(? IS NULL OR deleted_id <> ?)',
              )
              .all(deletedId, deletedId);
            return references().shares(pointers);
          }),
          {
            warehouse: this.warehouse,
            finish: (filesRemoved) => this.removePurgedTabular(deletedId, {
              ...identifier,
            }, filesRemoved),
            assertNoReservedLocationOverlap: (locations) =>
              this.assertNoOverlappingReservedLocations(key, locations),
          },
        );
        result.purged++;
      } catch {
        result.failed++;
        this.withTransaction(() => this.db
          .prepare(
            'UPDATE iceberg_catalog_deleted_tabulars SET ' +
              'purge_started_at_ms = ? WHERE catalog_name = ? AND ' +
              'deleted_id = ? AND purge_started_at_ms = ?',
          )
          .run(claimTime - purgeLeaseMs, this.name, deletedId, claimTime));
      }
    }
    return result;
  }

  private removePurgedTabular(
    deletedId: string,
    identifier: TableIdentifier,
    filesRemoved: boolean,
  ): void {
    this.withTransaction(() => {
      if (filesRemoved) {
        this.deleteTableLocation(this.objectKey(identifier));
      }
      this.db.prepare(
        'DELETE FROM iceberg_catalog_deleted_tabulars WHERE ' +
          'catalog_name = ? AND deleted_id = ? AND purge_started = 1',
      ).run(this.name, deletedId);
    });
  }

  hasApprovedDeletedTableStorage(
    deletedId: string,
    location: string,
    metadataLocation: string,
  ): boolean {
    const approval = this.db.prepare(
      'SELECT approved_storage_location ' +
        'FROM iceberg_catalog_deleted_tabulars ' +
        "WHERE catalog_name = ? AND deleted_id = ? AND object_type = 'TABLE' " +
        'AND metadata_location = ?',
    ).get(this.name, deletedId, metadataLocation);
    return typeof approval?.approved_storage_location === 'string' &&
      isSameLocation(approval.approved_storage_location, location);
  }

  async restoreDeletedTabular(
    deletedId: string,
    now = Date.now(),
  ): Promise<boolean> {
    const row = this.db
      .prepare(
        'SELECT deleted_id, namespace_json, table_name, object_type, ' +
          'metadata_location, previous_metadata_location, ' +
          'expires_at_ms, purge_started, approved_storage_location, ' +
          'approved_storage_uuid FROM ' +
          'iceberg_catalog_deleted_tabulars WHERE catalog_name = ? AND ' +
          'deleted_id = ?',
      )
      .get(this.name, deletedId);
    if (!row) {
      return false;
    }
    const type = tabularType(
      typeof row.object_type === 'string'
        ? row.object_type.toLowerCase()
        : row.object_type,
    );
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
    if (row.purge_started === 1) {
      throw catalogError(
        'INVALID_OPERATION', 'Deleted catalog object is being purged',
      );
    }
    const metadataLocation = string(
      row.metadata_location, 'deleted object metadata location',
    );
    const previousMetadataLocation = row.previous_metadata_location;
    if (
      previousMetadataLocation !== null &&
      typeof previousMetadataLocation !== 'string'
    ) {
      throw catalogError(
        'INVALID_METADATA', 'Invalid previous deleted object metadata location',
      );
    }
    const identifier = {
      namespace: deletedTabularNamespace(row.namespace_json),
      name: string(row.table_name, 'deleted object name'),
    };
    const key = this.objectKey(identifier);
    const tableMetadata = type === 'table'
      ? await readTableMetadata(this.io, metadataLocation)
      : undefined;
    const approval = restoredStorageApproval(row, tableMetadata);
    if (type === 'view') {
      await readMetastoreViewMetadata(
        this.io, metadataLocation, this.warehouse,
      );
    }
    return this.withTransaction(() => {
      const current = this.db
        .prepare(
          'SELECT purge_started, expires_at_ms FROM ' +
            'iceberg_catalog_deleted_tabulars WHERE catalog_name = ? AND ' +
            'deleted_id = ?',
        )
        .get(this.name, deletedId);
      if (!current) {
        return false;
      }
      if (
        current.purge_started === 1 ||
        Math.max(now, Date.now()) >=
          deletedTabularTimestamp(
            current.expires_at_ms, 'expiration time',
          )
      ) {
        throw catalogError(
          'INVALID_OPERATION', 'Deleted catalog object is no longer restorable',
        );
      }
      const removed = this.db
        .prepare(
          'DELETE FROM iceberg_catalog_deleted_tabulars ' +
            'WHERE catalog_name = ? ' +
            'AND deleted_id = ?',
        )
        .run(this.name, deletedId).changes;
      if (removed !== 1) {
        return false;
      }
      this.insertObject(
        key,
        type,
        metadataLocation,
        false,
        false,
        tableMetadata?.location,
        previousMetadataLocation ?? undefined,
        false, false, undefined, approval,
      );
      this.db.prepare(
        'UPDATE iceberg_catalog_tasks SET task_status = \'cancelled\', ' +
          'updated_at_ms = ?, worker_id = NULL, lease_expires_at_ms = NULL, ' +
          'heartbeat_at_ms = NULL WHERE catalog_name = ? AND dedupe_key = ? ' +
          'AND task_status = \'queued\'',
      ).run(
        Date.now(), this.name, 'deleted-tabular-purge:' + deletedId,
      );
      return true;
    });
  }

}
