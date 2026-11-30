import { IcebergError } from '../../../errors.js';
import type { StatementSync } from 'node:sqlite';
import {
  CommitConflictError,
  LocalCommitUnknownError,
  type metadataCodec,
} from '../../../table/local/metadata.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import { isRecord } from '../../../metadata/index.js';
import {
  readMetastorePointer,
  metastoreMetadataVersion as metadataVersion,
  encodeMetastoreObject,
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
  type metastoreMetadataRoot,
} from '../location.js';
import type {
  LocalTableCommitStore,
  LocalTableVersion,
} from '../../../table/local-table.js';
import { commitTableMetadata as commitMetadata } from '../commit-metadata.js';
import type {
  TableIdentifier,
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from '../../types.js';
import type { TableMetadata } from '../../../metadata/index.js';
import { cleanupFiles } from '../../../io/file-io.js';
import {
  objectRelation,
  objectKey,
  sqliteBusy,
  assertSQLiteCleanupClaims,
  queueSQLiteMetadataCleanup,
  sqliteCleanupExists,
  sqliteCleanupQueue,
} from './common.js';
import type { CatalogObjectKey, CatalogObjectKind } from './common.js';
import { SQLiteCatalogNamespaces } from './namespaces.js';

export class SQLiteCatalogPointers extends SQLiteCatalogNamespaces {

  protected get managesMetadataCleanup(): boolean {
    return sqliteCleanupExists(this.db);
  }

  async runMetadataCleanup(
    options: MetadataCleanupOptions = {},
  ): Promise<MetadataCleanupResult> {
    if (!this.managesMetadataCleanup) {
      throw new IcebergError(
        'INVALID_OPERATION', 'Managed remote metadata cleanup is disabled',
      );
    }
    const { drainMetadataCleanup } = await import('../cleanup.js');
    return drainMetadataCleanup(
      sqliteCleanupQueue(
        this.db, this.name,
        (work) => this.withTransaction(work),
        () => this.hasRecordType(),
      ),
      this.io,
      options,
    );
  }

  protected assertCleanupReferences(
    locations: string[], state?: Parameters<typeof metadataReferences>[1],
  ): void {
    assertSQLiteCleanupClaims(this.db, metadataReferences(locations, state));
  }

  protected enqueueMetadataCleanup(
    changes: readonly MetadataHistoryChange[],
  ): void {
    queueSQLiteMetadataCleanup(
      this.db, metadataCleanupCandidates(this.name, changes),
    );
  }

  protected objectKey(id: TableIdentifier): CatalogObjectKey {
    return objectKey(this.name, id);
  }

  protected readPointer(
    key: CatalogObjectKey,
    kind: CatalogObjectKind,
  ): string | undefined {
    if (kind === 'function' && !this.hasFunctionRelation()) {
      return;
    }
    const row = this.db
      .prepare(
        'SELECT metadata_location FROM ' +
          `${objectRelation(kind)}` +
          ' WHERE catalog_name = ? AND table_namespace = ? AND table_name ' +
          '= ?' +
          this.objectFilter(kind),
      )
      .get(...key);
    if (!row) {
      return;
    }
    if (typeof row.metadata_location !== 'string' || !row.metadata_location) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Invalid SQLite catalog metadata pointer',
      );
    }
    return row.metadata_location;
  }

  tableExists(id: TableIdentifier): boolean {
    return this.readPointer(this.objectKey(id), 'table') !== undefined;
  }

  viewExists(id: TableIdentifier): boolean {
    return this.readPointer(this.objectKey(id), 'view') !== undefined;
  }

  protected async readMetadata<T>(
    key: CatalogObjectKey,
    kind: CatalogObjectKind,
    read: (io: FileIO, location: string) => Promise<T>,
  ): Promise<{ metadata: T; metadataLocation: string }> {
    return readMetastorePointer(
      this.readPointer(key, kind),
      () => this.readPointer(key, kind),
      (location) => read(this.io, location),
      'No such SQLite catalog ' + kind + ' ' + key.slice(1).join('.'),
    );
  }

  private prepareTableWrite(
    typed: string,
    legacy: string,
    missingType: string,
  ): StatementSync {
    try {
      return this.db.prepare(typed);
    } catch (error) {
      if (
        !isRecord(error) ||
        error.code !== 'ERR_SQLITE_ERROR' ||
        error.errcode !== 1 ||
        error.message !== missingType
      ) {
        throw error;
      }
      // Another catalog connection can upgrade the schema between prepares.
      return this.db.prepare(this.hasRecordType() ? typed : legacy);
    }
  }

  protected swapPointer(
    key: CatalogObjectKey,
    kind: CatalogObjectKind,
    expected: string,
    location: string,
  ): void {
    this.assertStorageTransactionIdle();
    const sql =
      `UPDATE ${objectRelation(
        kind)} SET metadata_location = ?, previous_metadata_location = ? ` +
      ('WHERE catalog_name = ? AND table_namespace = ? AND table_name = ' +
        '? AND metadata_location = ?');
    const update =
      kind === 'table'
        ? this.prepareTableWrite(
            sql + " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)",
            sql,
            'no such column: iceberg_type',
          )
        : this.db.prepare(sql + this.objectFilter(kind));
    const changed = update.run(location, expected, ...key, expected).changes;
    if (!changed) {
      throw new CommitConflictError();
    }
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
            const swap = () => this.swapPointer(key, 'table', expected, path);
            if (!this.managesMetadataCleanup) {
              swap();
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
        changes, retained, this.io, !this.managesMetadataCleanup,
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
        await this.withStorageTransaction(async () => {
          removeLocal();
          await deleteUnreferencedRemoteMetadata(this.io, remote, retained);
        }, () => undefined);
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
    });
  }

  protected dropObject(id: TableIdentifier, kind: CatalogObjectKind): boolean {
    this.assertStorageTransactionIdle();
    return (
      this.db
        .prepare(
          'DELETE FROM iceberg_tables WHERE catalog_name = ? AND ' +
            'table_namespace = ? AND table_name = ?' +
            this.objectFilter(kind),
        )
        .run(...this.objectKey(id)).changes !== 0
    );
  }

  protected writeObjectMetadata(
    version: number,
    state: Parameters<typeof metastoreMetadataRoot>[0],
    swap: (location: string) => void,
  ): Promise<string> {
    const { contents, codec } = encodeMetastoreObject(
      state, this.storage !== undefined,
    );
    return this.publishMetadata(
      version,
      contents,
      codec,
      state,
      swap,
    );
  }

  protected stageMetadata(
    version: number,
    contents: string,
    codec: ReturnType<typeof metadataCodec>,
    state: Parameters<typeof metastoreMetadataRoot>[0],
  ): Promise<string> {
    if (this.closed) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'SQLite catalog is closed',
      );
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
}
