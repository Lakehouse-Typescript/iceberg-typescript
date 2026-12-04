import {
  catalogCommitConflictError,
  catalogError,
  sqliteTransactionUnknownError,
} from '../../../errors.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import type { LocalTable } from '../../../../table/local-table.js';
import type { WriteOptions } from '../../../../write/control.js';
import type { MetastoreTableMetadataChange } from '../../types.js';
import type {
  TransactionPointer,
  TransactionPointerUpdate,
  TransactionTable,
} from '../../transactions/transaction.js';
import {
  SQLiteTransactionUnknownError,
  missingFile,
  sqliteBusy,
} from '../database.js';
import type { SQLiteTransaction } from '../database.js';
import { SQLiteCatalogTableLocationValidation } from
  '../locations/validation.js';
import {
  metastoreMetadataVersion as metadataVersion,
} from '../../catalog/metadata.js';
import type { TableIdentifier } from '../../../types.js';
import { createStorageLocationPathCache } from '../../locations/location.js';

export class SQLiteCatalogTransactions
  extends SQLiteCatalogTableLocationValidation
{
  private async loadTransactionTables(tables: readonly TransactionTable[]) {
    const { openStoredLocalTable } =
      await import('../../../../table/local-table.js');
    for (;;) {
      const targets = this.withTransaction(
        () =>
          tables.map(({ key, store }) => {
            const location = this.readPointer(key, 'table');
            if (!location) {
              throw catalogError(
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

  private async commitTransactionPointers(
    expected: readonly TransactionPointer[],
    updates: readonly TransactionPointerUpdate[],
  ): Promise<void> {
    const pathCache = createStorageLocationPathCache();
    for (const update of updates) {
      const metadata = update.change?.after ?? update.metadata;
      if (!metadata) {
        throw catalogError(
          'INTERNAL_ERROR', 'Missing table metadata for transaction commit',
        );
      }
      await this.validateTablePathsAgainstCatalog(
        metadata,
        update.key,
        {
          allowEncryptedSnapshots: true,
          pathCache,
          ...(update.change && { previousMetadata: update.change.before }),
        },
      );
    }
    let committing = false;
    try {
      await this.withTransactionAsync(() => {
        for (const { key, location } of expected) {
          if (this.readPointer(key, 'table') !== location) {
            throw catalogCommitConflictError(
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
              undefined,
              true,
            );
          } else {
            if (!change) {
              throw catalogError(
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
        throw catalogCommitConflictError(
          'SQLite catalog was busy during metadata publication',
        );
      }
      if (!committing) {
        throw error;
      }
      throw sqliteTransactionUnknownError(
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
      await import('../../transactions/transaction.js');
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
        await this.commitTransactionPointers(expected, updates);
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
    const { commitMetastoreMetadataTransaction } = await import(
      '../../transactions/metadata.js'
    );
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
        await this.commitTransactionPointers(expected, updates);
      },
      isUnknownOutcome: (error) =>
        error instanceof SQLiteTransactionUnknownError,
      cleanupHistory: (history, retained) =>
        this.cleanupMetadataHistory(history, retained),
    });
  }
}
