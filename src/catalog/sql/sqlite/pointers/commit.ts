import {
  moveSQLiteResourceGrants,
  removeSQLiteResourceGrants,
} from '../authorization/authorization.js';
import { authorizationResourceKey } from '../../../server/authorization.js';
import {
  catalogLocalCommitUnknownError,
  catalogCommitConflictError,
  catalogError,
  IcebergError,
} from '../../../errors.js';
import {
  CommitConflictError,
  type metadataCodec,
} from '../../../../table/local/metadata.js';
import {
  encodeMetastoreObject,
  isTableMetadata,
  metastoreMetadataVersion as metadataVersion,
  stageMetastoreMetadata,
} from '../../catalog/metadata.js';
import {
  deleteUnreferencedMetadata,
  deleteUnreferencedRemoteMetadata,
  planMetadataRemovals,
  addMetadataPointerPaths,
  retainedMetadataPaths,
} from '../../maintenance/retention.js';
import type { MetadataHistoryChange } from '../../maintenance/retention.js';
import { type metastoreMetadataRoot } from '../../locations/location.js';
import type {
  TableIdentifier,
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from '../../../types.js';
import type { TableMetadata } from '../../../../metadata/index.js';
import { cleanupFiles } from '../../../../io/files/file-io.js';
import { sqliteBusy } from '../database.js';
import {
  isSQLiteLocationIndexComplete,
  markSQLiteLocationIndexComplete,
} from '../catalog/location-tracking.js';
import type { CatalogObjectKey, CatalogObjectKind } from '../database.js';
import type {
  LocalTableCommitStore,
  LocalTableVersion,
} from '../../../../table/local-table.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import { SQLiteCatalogPointerInserts } from './inserts.js';
import { validateTablePaths } from '../../locations/table-paths.js';

export class SQLiteCatalogCommitPointers extends SQLiteCatalogPointerInserts {
  private assertTableCommitHead(key: CatalogObjectKey, expected: string): void {
    const current = this.readPointer(key, 'table');
    if (!current) {
      throw catalogError('CATALOG_NOT_FOUND', 'The table no longer exists');
    }
    if (current !== expected) {
      throw catalogCommitConflictError();
    }
  }

  async commitTableMetadata(
    id: TableIdentifier,
    expectedMetadataLocation: string,
    metadata: TableMetadata,
    options?: TableMetadataCommitOptions,
  ): Promise<TableMetadataCommitResult> {
    const key = this.objectKey(id);
    const { commitTableMetadata: commitMetadata } =
      await import('../../transactions/commit-metadata.js');
    return commitMetadata(
      this.store(key),
      expectedMetadataLocation,
      metadata,
      options,
    );
  }

  protected async cleanupMetadataHistory(
    changes: readonly MetadataHistoryChange[],
    retainedStates = changes.map((change) => change.after),
  ): Promise<void> {
    if (!changes.length) {
      return;
    }
    try {
      const retained = retainedMetadataPaths(retainedStates);
      const { local, remote } = await planMetadataRemovals(
        changes,
        retained,
        this.io,
        !this.managesMetadataCleanup,
      );
      if (!local.length && !remote.length) {
        return;
      }
      const removeLocal = () => {
        const rows = this.db
          .prepare(
            'SELECT metadata_location, previous_metadata_location FROM ' +
              'iceberg_tables UNION ALL ' +
              'SELECT metadata_location, previous_metadata_location FROM ' +
              'iceberg_catalog_deleted_tabulars',
          )
          .all();
        addMetadataPointerPaths(retained, rows);
        deleteUnreferencedMetadata(local, retained);
      };
      if (remote.length) {
        await this.withStorageTransaction(
          async () => {
            removeLocal();
            await deleteUnreferencedRemoteMetadata(this.io, remote, retained);
          },
          () => undefined,
        );
      } else {
        if (this.storageTransaction) {
          await this.storageTransaction.catch(() => {});
        }
        this.withTransaction(removeLocal);
      }
    } catch {
      // SQLite has already committed by the time cleanup starts.
    }
  }
  protected renameObject(
    from: TableIdentifier,
    to: TableIdentifier,
    kind: CatalogObjectKind,
    approved?: TableMetadataCommitResult,
    moveResourceGrants = false,
    expectedMetadataLocation = approved?.metadataLocation,
  ): void {
    const source = this.objectKey(from);
    const destination = this.objectKey(to);
    this.withTransaction(() => {
      if (!this.namespaceExists(to.namespace)) {
        throw catalogError(
          'CATALOG_NOT_FOUND',
          'No such SQLite catalog namespace ' + destination[1],
        );
      }
      const current = this.readPointer(source, kind);
      if (!current) {
        throw catalogError(
          'CATALOG_NOT_FOUND',
          'No such SQLite catalog ' + kind + ' ' + source.slice(1).join('.'),
        );
      }
      if (expectedMetadataLocation !== undefined &&
          current !== expectedMetadataLocation) {
        throw catalogCommitConflictError(
          'Table metadata changed before rename',
        );
      }
      if (source[1] === destination[1] && source[2] === destination[2]) {
        return;
      }
      if (
        this.db
          .prepare(
            'SELECT 1 FROM iceberg_tables WHERE catalog_name = ? AND ' +
              'table_namespace = ? AND table_name = ?',
          )
          .get(...destination)
      ) {
        throw catalogCommitConflictError(
          'SQLite catalog table or view already exists ' +
            destination.slice(1).join('.'),
          'CATALOG_ALREADY_EXISTS',
        );
      }
      this.db
        .prepare(
          'UPDATE iceberg_tables SET table_namespace = ?, table_name = ? ' +
            ('WHERE catalog_name = ? AND table_namespace = ? AND ' +
              'table_name = ?') +
            this.objectFilter(kind),
        )
        .run(destination[1], destination[2], ...source);
      if (kind === 'table') {
        const complete = isSQLiteLocationIndexComplete(this.db, source);
        if (approved) {
          this.setTableStorageApproval(destination, approved.metadata);
        }
        const locationIndex = 'iceberg_catalog_table_locations';
        this.db
          .prepare(
            `DELETE FROM ${locationIndex} WHERE ` +
              'catalog_name = ? AND table_namespace = ? AND table_name = ?',
          )
          .run(...destination);
        this.db
          .prepare(
            'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
              'catalog_name = ? AND table_namespace = ? AND table_name = ?',
          )
          .run(...destination);
        this.db
          .prepare(
            'DELETE FROM iceberg_catalog_table_metadata_prefixes WHERE ' +
              'catalog_name = ? AND table_namespace = ? AND table_name = ?',
          )
          .run(...destination);
        this.db
          .prepare(
            `UPDATE ${locationIndex} SET table_namespace = ?, table_name = ? ` +
              'WHERE catalog_name = ? AND table_namespace = ? ' +
                'AND table_name = ?',
          )
          .run(destination[1], destination[2], ...source);
        this.db
          .prepare(
            'UPDATE iceberg_catalog_table_location_prefixes SET ' +
              'table_namespace = ?, table_name = ? WHERE ' +
              'catalog_name = ? AND table_namespace = ? AND table_name = ?',
          )
          .run(destination[1], destination[2], ...source);
        this.db
          .prepare(
            'UPDATE iceberg_catalog_table_metadata_prefixes SET ' +
              'table_namespace = ?, table_name = ? WHERE ' +
              'catalog_name = ? AND table_namespace = ? AND table_name = ?',
          )
          .run(destination[1], destination[2], ...source);
        if (complete) {
          markSQLiteLocationIndexComplete(this.db, destination);
        }
        this.db
          .prepare(
            'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
              'catalog_name = ? AND table_namespace = ? AND table_name = ?',
          )
          .run(...destination);
      }
      if (moveResourceGrants) {
        moveSQLiteResourceGrants(
          this.db,
          this.name,
          authorizationResourceKey({ type: kind, identifier: from }),
          authorizationResourceKey({ type: kind, identifier: to }),
        );
      }
    });
  }
  protected dropObject(
    id: TableIdentifier,
    kind: CatalogObjectKind,
    removeResourceGrants = false,
  ): boolean {
    this.assertStorageTransactionIdle();
    return this.withTransaction(() => {
      const changed =
        this.db
          .prepare(
            'DELETE FROM iceberg_tables WHERE catalog_name = ? AND ' +
              'table_namespace = ? AND table_name = ?' +
              this.objectFilter(kind),
          )
          .run(...this.objectKey(id)).changes !== 0;
      if (kind === 'table' && changed) {
        this.deleteTableLocation(this.objectKey(id));
      }
      if (changed && removeResourceGrants) {
        removeSQLiteResourceGrants(
          this.db,
          this.name,
          authorizationResourceKey({ type: kind, identifier: id }),
        );
      }
      return changed;
    });
  }
  protected writeObjectMetadata(
    version: number,
    state: Parameters<typeof metastoreMetadataRoot>[0],
    swap: (location: string) => void,
  ): Promise<string> {
    const { contents, codec } = encodeMetastoreObject(
      state,
      this.storage !== undefined,
    );
    return this.publishMetadata(version, contents, codec, state, swap);
  }
  protected stageMetadata(
    version: number,
    contents: string,
    codec: ReturnType<typeof metadataCodec>,
    state: Parameters<typeof metastoreMetadataRoot>[0],
  ): Promise<string> {
    if (this.closed) {
      throw catalogError('INVALID_OPERATION', 'SQLite catalog is closed');
    }
    return stageMetastoreMetadata(
      version, contents, codec, state, this.io, this.warehouse,
    );
  }
  protected async publishMetadata(
    version: number,
    contents: string,
    codec: ReturnType<typeof metadataCodec>,
    state: Parameters<typeof metastoreMetadataRoot>[0],
    swap: (location: string) => void | Promise<void>,
    beforeCommit?: () => Promise<void>,
    tableKey?: CatalogObjectKey,
    expectedMetadataLocation?: string,
  ): Promise<string> {
    const checkHead = () => {
      if (tableKey && expectedMetadataLocation !== undefined) {
        this.assertTableCommitHead(tableKey, expectedMetadataLocation);
      }
    };
    checkHead();
    let location: string;
    try {
      location = await this.stageMetadata(version, contents, codec, state);
    } catch (error) {
      checkHead();
      throw error;
    }
    try {
      checkHead();
      if (beforeCommit) {
        await beforeCommit();
      }
      if (isTableMetadata(state)) {
        if (tableKey) {
          const previousLocation = this.readPointer(tableKey, 'table');
          const previousMetadata = previousLocation
            ? await readTableMetadata(this.io, previousLocation)
            : undefined;
          await this.validateTablePathsAgainstCatalog(state, tableKey, {
            metadataLocation: location,
            ...(previousMetadata !== undefined && { previousMetadata }),
            allowEncryptedSnapshots: true,
          });
        } else {
          await validateTablePaths(this.io, state, {
            warehouse: this.warehouse,
            metadataLocation: location,
            allowEncryptedSnapshots: true,
          });
        }
      }
    } catch (error) {
      await cleanupFiles(this.io, [location]);
      checkHead();
      throw error;
    }
    try {
      if (this.storageTransaction) {
        await this.storageTransaction.catch(() => {});
      }
      await swap(location);
    } catch (error) {
      if (
        this.closed ||
        error instanceof IcebergError ||
        error instanceof CommitConflictError ||
        sqliteBusy(error)
      ) {
        await cleanupFiles(this.io, [location]);
        if (sqliteBusy(error)) {
          throw catalogCommitConflictError(
            'SQLite catalog was busy during metadata publication',
          );
        }
        throw error;
      }
      throw catalogLocalCommitUnknownError(location, error);
    }
    return location;
  }

  protected store(key: CatalogObjectKey): LocalTableCommitStore {
    return {
      ...(this.storage && { io: this.storage }),
      load: async (): Promise<LocalTableVersion> => {
        const { metadata: state, metadataLocation: location } =
          await this.readMetadata(key, 'table', readTableMetadata);
        return { location, state, version: metadataVersion(location) };
      },
      commit: async (
        expected,
        version,
        contents,
        codec,
        state,
        previous,
        beforeCommit,
      ) => {
        const location = await this.publishMetadata(
          version,
          contents,
          codec,
          state,
          async (path) => {
            const swap = () =>
              this.swapPointer(key, 'table', expected, path, state.location);
            if (!this.managesMetadataCleanup) {
              await this.withTransactionAsync(swap);
              return;
            }
            await this.withTransactionAsync(() => {
              this.assertCleanupReferences([path, expected], state);
              swap();
              if (previous) {
                this.enqueueMetadataCleanup([
                  { before: previous, after: state },
                ]);
              }
            });
          },
          beforeCommit,
          key,
          expected,
        );
        if (previous) {
          await this.cleanupMetadataHistory([
            { before: previous, after: state },
          ]);
        }
        return location;
      },
    };
  }
}
