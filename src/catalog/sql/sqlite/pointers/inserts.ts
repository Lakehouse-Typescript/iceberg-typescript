import type { TableStoragePlacement } from '../../../types.js';
import { catalogCommitConflictError } from '../../../errors.js';
import { initializeFunctionRelation } from '../../catalog/function.js';
import { assertLocalMetadataPresent } from '../../maintenance/retention.js';
import { unregisteredTableLocationReservationExpiresAtMs } from
  '../../locations/base.js';
import type { UnregisteredTableReservation } from
  '../../locations/reservation-overlap.js';
import { objectRelation } from '../database.js';
import type { CatalogObjectKey, CatalogObjectKind } from '../database.js';
import { SQLiteCatalogPathGuard } from '../security/path-guard.js';

export class SQLiteCatalogPointerInserts extends SQLiteCatalogPathGuard {
  private assertInsertAllowed(
    key: CatalogObjectKey,
    kind: CatalogObjectKind,
    location: string,
    registering: boolean,
  ): void {
    if (registering) {
      this.assertCleanupReferences([location]);
    }
    if (registering && !this.storage) {
      assertLocalMetadataPresent(location);
    }
    if (this.strictNamespaces && key[1] && !this.namespaces(key[1]).length) {
      throw catalogCommitConflictError(
        'No such SQLite catalog namespace ' + key[1],
        'CATALOG_NOT_FOUND',
      );
    }
    if (kind === 'function') {
      this.db.exec(initializeFunctionRelation);
    }
    if (kind === 'view' && !this.hasRecordType()) {
      throw catalogCommitConflictError(
        'SQLite catalog views require JDBC schema v1',
        'UNSUPPORTED_FEATURE',
      );
    }
  }

  protected insertObject(
    key: CatalogObjectKey,
    kind: CatalogObjectKind,
    location: string,
    registering = false,
    transaction = true,
    tableLocation?: string,
    previousMetadataLocation?: string,
    requireLocationReservation = false,
    overwrite = false,
    reclaimReservation?: UnregisteredTableReservation,
    approvedPlacement?: TableStoragePlacement,
  ): void {
    const insertObject = () => {
      this.assertInsertAllowed(key, kind, location, registering);
      if (reclaimReservation) {
        const deleted = this.db.prepare(
          'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
            'catalog_name = ? AND table_namespace = ? AND table_name = ? AND ' +
            'table_location = ? AND metadata_json = ? AND expires_at_ms = ?',
        ).run(
          ...reclaimReservation.key,
          reclaimReservation.location,
          reclaimReservation.metadataJson,
          unregisteredTableLocationReservationExpiresAtMs,
        );
        if (!deleted.changes) {
          throw catalogCommitConflictError(
            'Table location reservation changed',
          );
        }
      }
      if (overwrite && kind === 'table') {
        const changed = this.db
          .prepare(
            'UPDATE iceberg_tables SET metadata_location = ?, ' +
              'previous_metadata_location = NULL WHERE catalog_name = ? ' +
              'AND table_namespace = ? AND table_name = ?' +
              this.objectFilter('table'),
          )
          .run(location, ...key).changes;
        if (changed) {
          this.setTableStorageApproval(key, approvedPlacement);
          if (tableLocation !== undefined) {
            this.writeTableLocation(
              key, location, tableLocation, false, false, true,
            );
          }
          return;
        }
      }
      const base =
        'INSERT INTO ' +
        `${objectRelation(kind)}` +
        ' (catalog_name, table_namespace, table_name, metadata_location, ' +
        'previous_metadata_location';
      const conflict = ' ON CONFLICT DO NOTHING';
      const previous = previousMetadataLocation === undefined ? 'NULL' : '?';
      const values = previousMetadataLocation === undefined
        ? [...key, location]
        : [...key, location, previousMetadataLocation];
      const legacy =
        base + ') VALUES (?, ?, ?, ?, ' + previous + ')' + conflict;
      const insert =
        kind === 'table'
          ? this.prepareTableWrite(
              base +
                ", iceberg_type) VALUES (?, ?, ?, ?, " +
                previous +
                ", 'TABLE')" +
                conflict,
              legacy,
              'table iceberg_tables has no column named iceberg_type',
            )
          : this.db.prepare(
              kind === 'view'
                ? base +
                    ", iceberg_type) VALUES (?, ?, ?, ?, " +
                    previous +
                    ", 'VIEW')" +
                    conflict
                : legacy,
            );
      const changed = insert.run(...values).changes;
      if (!changed) {
        throw catalogCommitConflictError(
          'SQLite catalog ' +
            (kind === 'function' ? 'function' : 'table or view') +
            ' already exists ' +
            key.slice(1).join('.'),
          'CATALOG_ALREADY_EXISTS',
        );
      }
      if (approvedPlacement) {
        this.setTableStorageApproval(key, approvedPlacement);
      }
      if (kind === 'table' && tableLocation !== undefined) {
        this.writeTableLocation(
          key,
          location,
          tableLocation,
          false,
          requireLocationReservation,
          true,
        );
      }
    };
    if (transaction) {
      this.withTransaction(insertObject);
    } else {
      insertObject();
    }
  }
}
