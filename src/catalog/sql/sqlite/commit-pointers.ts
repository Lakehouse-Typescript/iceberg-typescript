import { IcebergError } from '../../../errors.js';
import {
  CommitConflictError,
  LocalCommitUnknownError,
  type metadataCodec,
} from '../../../table/local/metadata.js';
import {
  encodeMetastoreObject,
  metastoreMetadataVersion as metadataVersion,
  stageMetastoreMetadata,
} from '../metadata.js';
import { initializeFunctionRelation } from '../function.js';
import {
  assertLocalMetadataPresent,
  deleteUnreferencedMetadata,
  deleteUnreferencedRemoteMetadata,
  planMetadataRemovals,
  addMetadataPointerPaths,
  retainedMetadataPaths,
} from '../retention.js';
import type { MetadataHistoryChange } from '../retention.js';
import { type metastoreMetadataRoot } from '../location.js';
import { commitTableMetadata as commitMetadata } from '../commit-metadata.js';
import type {
  TableIdentifier,
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from '../../types.js';
import type { TableMetadata } from '../../../metadata/index.js';
import { cleanupFiles } from '../../../io/file-io.js';
import { objectRelation, sqliteBusy } from './common.js';
import type { CatalogObjectKey, CatalogObjectKind } from './common.js';
import type {
  LocalTableCommitStore,
  LocalTableVersion,
} from '../../../table/local-table.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import { SQLiteCatalogPointers } from './pointers.js';

export class SQLiteCatalogCommitPointers extends SQLiteCatalogPointers {
  commitTableMetadata(
    id: TableIdentifier,
    expectedMetadataLocation: string,
    metadata: TableMetadata,
    options?: TableMetadataCommitOptions,
  ): Promise<TableMetadataCommitResult> {
    return commitMetadata(
      this.store(this.objectKey(id)),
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
              'iceberg_tables',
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
  protected insertObject(
    key: CatalogObjectKey,
    kind: CatalogObjectKind,
    location: string,
    registering = false,
    transaction = true,
    tableLocation?: string,
  ): void {
    const insertObject = () => {
      if (registering) {
        this.assertCleanupReferences([location]);
      }
      if (registering && !this.storage) {
        assertLocalMetadataPresent(location);
      }
      if (this.strictNamespaces && key[1] && !this.namespaces(key[1]).length) {
        throw new CommitConflictError(
          'No such SQLite catalog namespace ' + key[1],
          'CATALOG_NOT_FOUND',
        );
      }
      if (kind === 'function') {
        this.db.exec(initializeFunctionRelation);
      }
      if (kind === 'view' && !this.hasRecordType()) {
        throw new CommitConflictError(
          'SQLite catalog views require JDBC schema v1',
          'UNSUPPORTED_FEATURE',
        );
      }
      const base =
        'INSERT INTO ' +
        `${objectRelation(kind)}` +
        ' (catalog_name, table_namespace, table_name, metadata_location, ' +
        'previous_metadata_location';
      const conflict = ' ON CONFLICT DO NOTHING';
      const legacy = base + ') VALUES (?, ?, ?, ?, NULL)' + conflict;
      const insert =
        kind === 'table'
          ? this.prepareTableWrite(
              base +
                ", iceberg_type) VALUES (?, ?, ?, ?, NULL, 'TABLE')" +
                conflict,
              legacy,
              'table iceberg_tables has no column named iceberg_type',
            )
          : this.db.prepare(
              kind === 'view'
                ? base +
                    ", iceberg_type) VALUES (?, ?, ?, ?, NULL, 'VIEW')" +
                    conflict
                : legacy,
            );
      const changed = insert.run(...key, location).changes;
      if (!changed) {
        throw new CommitConflictError(
          'SQLite catalog ' +
            (kind === 'function' ? 'function' : 'table or view') +
            ' already exists ' +
            key.slice(1).join('.'),
          'CATALOG_ALREADY_EXISTS',
        );
      }
      if (kind === 'table' && tableLocation !== undefined) {
        this.writeTableLocation(key, location, tableLocation);
      }
    };
    if (transaction) {
      this.withTransaction(insertObject);
    } else {
      insertObject();
    }
  }
  protected renameObject(
    from: TableIdentifier,
    to: TableIdentifier,
    kind: CatalogObjectKind,
  ): void {
    const source = this.objectKey(from);
    const destination = this.objectKey(to);
    this.withTransaction(() => {
      if (!this.namespaceExists(to.namespace)) {
        throw new IcebergError(
          'CATALOG_NOT_FOUND',
          'No such SQLite catalog namespace ' + destination[1],
        );
      }
      if (!this.readPointer(source, kind)) {
        throw new IcebergError(
          'CATALOG_NOT_FOUND',
          'No such SQLite catalog ' + kind + ' ' + source.slice(1).join('.'),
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
        throw new CommitConflictError(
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
      }
    });
  }
  protected dropObject(id: TableIdentifier, kind: CatalogObjectKind): boolean {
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
      throw new IcebergError('INVALID_OPERATION', 'SQLite catalog is closed');
    }
    return stageMetastoreMetadata(version, contents, codec, state, this.io);
  }
  protected async publishMetadata(
    version: number,
    contents: string,
    codec: ReturnType<typeof metadataCodec>,
    state: Parameters<typeof metastoreMetadataRoot>[0],
    swap: (location: string) => void,
    beforeCommit?: () => Promise<void>,
  ): Promise<string> {
    const location = await this.stageMetadata(version, contents, codec, state);
    try {
      if (beforeCommit) {
        await beforeCommit();
      }
    } catch (error) {
      await cleanupFiles(this.io, [location]);
      throw error;
    }
    try {
      if (this.storageTransaction) {
        await this.storageTransaction.catch(() => {});
      }
      swap(location);
    } catch (error) {
      if (
        this.closed ||
        error instanceof CommitConflictError ||
        sqliteBusy(error)
      ) {
        await cleanupFiles(this.io, [location]);
        if (sqliteBusy(error)) {
          throw new CommitConflictError(
            'SQLite catalog was busy during metadata publication',
          );
        }
        throw error;
      }
      throw new LocalCommitUnknownError(location, error);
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
          (path) => {
            const swap = () =>
              this.swapPointer(key, 'table', expected, path, state.location);
            if (!this.managesMetadataCleanup) {
              this.withTransaction(swap);
              return;
            }
            this.withTransaction(() => {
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
