import { IcebergError } from '../../../errors.js';
import {
  CommitConflictError,
  metadataCodec,
} from '../../../table/local/metadata.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import type { LocalTransaction } from '../../../table/local/transaction.js';
import type { Schema, TableMetadata } from '../../../metadata/index.js';
import {
  loadMetastoreTable,
  metastoreMetadataVersion as metadataVersion,
} from '../metadata.js';
import { canCleanRemoteMetadata } from '../retention.js';
import type {
  TableIdentifier,
} from '../../types.js';
import type {
  MetastoreTableTransactionMode,
  TransactionPointer,
  TransactionPointerUpdate,
  TransactionTable,
} from '../transaction.js';
import type { MetastoreTableMetadataChange } from '../types.js';
import {
  isRemoteMetastorePath,
  metastoreDirectory,
  metastoreObjectLocation,
} from '../location.js';
import { isTablePurge, purgeMetastoreTable } from '../purge.js';
import type {
  TableDropOptions,
  TablePurgeOptions,
} from '../purge.js';
import type { LocalTable } from '../../../table/local-table.js';
import type { WriteOptions } from '../../../write/control.js';
import {
  SQLiteTransactionUnknownError,
  sqliteBusy,
  missingFile,
} from './common.js';
import type { SQLiteCreateTableOptions, SQLiteTransaction } from './common.js';
import { SQLiteCatalogTableLocations } from './table-locations.js';

export class SQLiteCatalogTables extends SQLiteCatalogTableLocations {



  loadTable(
    id: TableIdentifier,
    options: Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    const store = this.store(this.objectKey(id));
    return loadMetastoreTable(store, options.signal);
  }

  private async loadTransactionTables(tables: readonly TransactionTable[]) {
    const { openStoredLocalTable } =
      await import('../../../table/local-table.js');
    for (;;) {
      const targets = this.withTransaction(
        () =>
          tables.map(({ key, store }) => {
            const location = this.readPointer(key, 'table');
            if (!location) {
              throw new IcebergError(
                'CATALOG_NOT_FOUND',
                'No such SQLite catalog table ' + key.slice(1).join('.'),
              );
            }
            return { key, store, location };
          }),
        false,
      );
      try {
        return await Promise.all(
          targets.map(async ({ key, store, location }) => ({
            key,
            store,
            table: await openStoredLocalTable(store, {
              state: await readTableMetadata(this.io, location),
              location,
              version: metadataVersion(location),
            }),
          })),
        );
      } catch (error) {
        if (
          !missingFile(error) ||
          !targets.some(
            ({ key, location }) => this.readPointer(key, 'table') !== location,
          )
        ) {
          throw error;
        }
      }
    }
  }

  private commitTransactionPointers(
    expected: readonly TransactionPointer[],
    updates: readonly TransactionPointerUpdate[],
  ): void {
    let committing = false;
    try {
      this.withTransaction(() => {
        for (const { key, location } of expected) {
          if (this.readPointer(key, 'table') !== location) {
            throw new CommitConflictError(
              'Table metadata changed during the SQLite transaction: ' +
                key.slice(1).join('.'),
            );
          }
        }
        const managed = this.managesMetadataCleanup;
        for (const {
          key, expected, location, change, tableLocation, metadata,
        } of updates) {
          if (managed) {
            this.assertCleanupReferences(
              [location, ...(expected === undefined ? [] : [expected])],
              change?.after ?? metadata,
            );
          }
          if (expected === undefined) {
            this.insertObject(
              key,
              'table',
              location,
              false,
              false,
              change?.after.location ?? tableLocation,
            );
          } else {
            if (!change) {
              throw new IcebergError(
                'INTERNAL_ERROR',
                'Missing metadata history for an existing table update',
              );
            }
            this.swapPointer(
              key,
              'table',
              expected,
              location,
              change.after.location,
            );
          }
        }
        if (managed) {
          const history = updates.flatMap(({ change }) =>
            change ? [change] : [],
          );
          if (history.length) {
            this.enqueueMetadataCleanup(history);
          }
        }
        committing = true;
      });
    } catch (error) {
      if (sqliteBusy(error)) {
        throw new CommitConflictError(
          'SQLite catalog was busy during metadata publication',
        );
      }
      if (!committing) {
        throw error;
      }
      throw new SQLiteTransactionUnknownError(
        updates.map((item) => item.location),
        error,
      );
    }
  }

  async transaction(
    ids: readonly TableIdentifier[],
    work: (transaction: SQLiteTransaction) => void | Promise<void>,
    options: WriteOptions = {},
  ): Promise<LocalTable[]> {
    const { commitMetastoreTransaction } =
      await import('../transaction.js');
    return commitMetastoreTransaction(ids, work, options, {
      name: 'SQLite',
      io: this.io,
      key: (id) => this.objectKey(id),
      store: (key) => this.store(key),
      exists: (key) => this.readPointer(key, 'table') !== undefined,
      load: (tables) => this.loadTransactionTables(tables),
      stage: (version, contents, codec, state) =>
        this.stageMetadata(version, contents, codec, state),
      publish: async (expected, updates) => {
        if (this.storageTransaction) {
          await this.storageTransaction.catch(() => {});
        }
        this.commitTransactionPointers(expected, updates);
      },
      isUnknownOutcome: (error) =>
        error instanceof SQLiteTransactionUnknownError,
      cleanupHistory: (changes, retained) =>
        this.cleanupMetadataHistory(changes, retained),
    });
  }

  async commitTableMetadataTransaction(
    changes: readonly MetastoreTableMetadataChange[],
    options: Pick<WriteOptions, 'signal'> = {},
  ): Promise<void> {
    const { commitMetastoreMetadataTransaction } =
      await import('../metadata-transaction.js');
    return commitMetastoreMetadataTransaction(changes, options, {
      name: 'SQLite',
      io: this.io,
      key: (id) => this.objectKey(id),
      store: (key) => this.store(key),
      exists: (key) => this.readPointer(key, 'table') !== undefined,
      load: (tables) => this.loadTransactionTables(tables),
      stage: (version, contents, codec, state) =>
        this.stageMetadata(version, contents, codec, state),
      publish: async (expected, updates) => {
        if (this.storageTransaction) {
          await this.storageTransaction.catch(() => {});
        }
        this.commitTransactionPointers(expected, updates);
      },
      isUnknownOutcome: (error) =>
        error instanceof SQLiteTransactionUnknownError,
      cleanupHistory: (history, retained) =>
        this.cleanupMetadataHistory(history, retained),
    });
  }

  async createTable(
    id: TableIdentifier,
    schema: Schema,
    options: SQLiteCreateTableOptions & Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    options.signal?.throwIfAborted();
    const key = this.objectKey(id);
    const store = this.store(key);
    const { location: custom, signal, ...metadataOptions } = options;
    const root = metastoreObjectLocation(
      this.warehouse, id, this.storage !== undefined, custom,
    );
    const { openStoredLocalTable, prepareLocalTableMetadata } =
      await import('../../../table/local-table.js');
    const { state, contents } = prepareLocalTableMetadata(
      root,
      schema,
      metadataOptions,
    );
    const location = await this.publishMetadata(
      0,
      contents,
      metadataCodec(state.properties),
      state,
      (path) =>
        this.insertObject(key, 'table', path, false, true, state.location),
      signal && (async () => signal.throwIfAborted()),
    );
    return openStoredLocalTable(store, { location, state, version: 0 });
  }

  async prepareTableMetadata(
    id: TableIdentifier,
    schema: Schema,
    options: SQLiteCreateTableOptions = {},
  ): Promise<TableMetadata> {
    const root = metastoreObjectLocation(
      this.warehouse, id, this.storage !== undefined, options.location,
    );
    const { prepareLocalTableMetadata } =
      await import('../../../table/local-table.js');
    return prepareLocalTableMetadata(root, schema, options).state;
  }

  tableOrViewExists(id: TableIdentifier): boolean {
    return this.db.prepare(
      'SELECT 1 FROM iceberg_tables WHERE catalog_name = ? AND ' +
        'table_namespace = ? AND table_name = ?',
    ).get(...this.objectKey(id)) !== undefined;
  }

  createTransaction(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: SQLiteCreateTableOptions = {},
    writeOptions: WriteOptions = {},
  ): Promise<LocalTable> {
    return this.replacement(id, schema, work, options, writeOptions, 'create');
  }

  replaceTransaction(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: SQLiteCreateTableOptions = {},
    writeOptions: WriteOptions = {},
  ): Promise<LocalTable> {
    return this.replacement(id, schema, work, options, writeOptions, 'replace');
  }

  createOrReplaceTransaction(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: SQLiteCreateTableOptions = {},
    writeOptions: WriteOptions = {},
  ): Promise<LocalTable> {
    return this.replacement(
      id, schema, work, options, writeOptions, 'create-or-replace',
    );
  }

  private async replacement(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: SQLiteCreateTableOptions,
    writeOptions: WriteOptions,
    mode: MetastoreTableTransactionMode,
  ): Promise<LocalTable> {
    const key = this.objectKey(id);
    const store = this.store(key);
    const { commitMetastoreReplacement } =
      await import('../transaction.js');
    return commitMetastoreReplacement(
      {
        store,
        warehouse: this.warehouse,
        identifier: id,
        name: 'SQLite',
        customStorage: this.storage !== undefined,
        mode,
        tableExists: () => this.readPointer(key, 'table'),
        viewExists: () => this.hasRecordType()
          ? this.readPointer(key, 'view')
          : undefined,
        publishCreate: (commit, beforeCommit) =>
          this.publishMetadata(
            commit.version,
            commit.contents,
            commit.codec,
            commit.state,
            (path) =>
              this.insertObject(
                key,
                'table',
                path,
                false,
                true,
                commit.state.location,
              ),
            beforeCommit,
          ),
      },
      schema,
      work,
      options,
      writeOptions,
    );
  }

  async registerTable(
    id: TableIdentifier,
    metadataLocation: string | URL,
  ): Promise<LocalTable> {
    const key = this.objectKey(id);
    const store = this.store(key);
    const location =
      metadataLocation instanceof URL
        ? metadataLocation.href
        : metadataLocation;
    const read = async () => {
      const state = await readTableMetadata(this.io, location);
      metastoreDirectory(state.location, this.storage !== undefined);
      return state;
    };
    let state: Awaited<ReturnType<typeof read>>;
    if (this.managesMetadataCleanup) {
      state = await read();
      this.withTransaction(() => {
        this.assertCleanupReferences([location], state);
        this.insertObject(
          key, 'table', location, true, false, state.location,
        );
      });
    } else if (
      isRemoteMetastorePath(location) && canCleanRemoteMetadata(this.io)
    ) {
      state = await this.withStorageTransaction(
        read,
        (state) => {
          this.assertCleanupReferences([location], state);
          this.insertObject(
            key, 'table', location, true, false, state.location,
          );
          return state;
        },
      );
    } else {
      state = await read();
      if (this.storageTransaction) {
        await this.storageTransaction.catch(() => {});
      }
      this.insertObject(key, 'table', location, true, true, state.location);
    }
    const { openStoredLocalTable } =
      await import('../../../table/local-table.js');
    return openStoredLocalTable(store, {
      location,
      state,
      version: metadataVersion(location),
    });
  }

  renameTable(from: TableIdentifier, to: TableIdentifier): void {
    this.renameObject(from, to, 'table');
  }

  dropTable(
    id: TableIdentifier,
    options?: false | { purge: false },
  ): boolean;
  dropTable(
    id: TableIdentifier,
    options: true | TablePurgeOptions,
  ): Promise<boolean>;
  dropTable(
    id: TableIdentifier,
    options: TableDropOptions,
  ): boolean | Promise<boolean>;
  dropTable(
    id: TableIdentifier,
    options: TableDropOptions = false,
  ): boolean | Promise<boolean> {
    return isTablePurge(options)
      ? this.purgeTable(id, options)
      : this.dropObject(id, 'table');
  }

  private async purgeTable(
    id: TableIdentifier,
    options: true | TablePurgeOptions,
  ): Promise<boolean> {
    const key = this.objectKey(id);
    const location = this.readPointer(key, 'table');
    if (!location) {
      return false;
    }
    return purgeMetastoreTable(this.io, location, options, (references) =>
      this.withTransaction(() => {
        const changed = this.db
          .prepare(
            'DELETE FROM iceberg_tables WHERE catalog_name = ? AND ' +
              'table_namespace = ? AND table_name = ?' +
              ' AND metadata_location = ?' +
              this.objectFilter('table'),
          )
          .run(...key, location).changes;
        if (!changed) {
          throw new CommitConflictError('Table metadata changed before purge');
        }
        this.deleteTableLocation(key);
        if (!references) {
          return false;
        }
        const metadata = references();
        const pointers = this.db
          .prepare(
            'SELECT metadata_location, previous_metadata_location FROM ' +
              'iceberg_tables',
          )
          .all();
        return metadata.shares(pointers);
      }),
    );
  }
}
