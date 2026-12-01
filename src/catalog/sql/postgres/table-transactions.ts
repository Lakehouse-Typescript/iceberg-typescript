import { IcebergError, hasErrorCode } from '../../../errors.js';
import { CommitConflictError } from '../../../table/local/metadata.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import {
  checkCommitStatus,
  commitStatusPolicy,
} from '../../../commit/status.js';
import { string } from '../../../metadata/index.js';
import {
  loadMetastoreTable,
  metastoreMetadataVersion,
  stageMetastoreMetadata,
} from '../metadata.js';
import type {
  TransactionPointer,
  TransactionPointerUpdate,
  TransactionTable,
} from '../transaction.js';
import type { MetastoreTableMetadataChange } from '../types.js';
import type { TableIdentifier } from '../../types.js';
import type { LocalTable } from '../../../table/local-table.js';
import type { WriteOptions } from '../../../write/control.js';
import { PostgreSQLTransactionUnknownError, transaction } from './common.js';
import type {
  PostgreSQLQueries,
  PostgreSQLTransaction,
  TableKey,
} from './common.js';
import { PostgreSQLCatalogTableLocations } from './table-locations.js';

export class PostgreSQLCatalogTableTransactions
  extends PostgreSQLCatalogTableLocations
{
  loadTable(
    id: TableIdentifier,
    options: Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    const store = this.store(this.key(id));
    return loadMetastoreTable(store, options.signal);
  }
  private async transactionLocations(
    db: PostgreSQLQueries,
    keys: readonly TableKey[],
    lock = false,
  ): Promise<(string | undefined)[]> {
    if (!keys.length) {
      return [];
    }
    const { rows } = await db.query(
      'SELECT (requested.position - 1)::int AS position, ' +
        'metadata_location FROM iceberg_tables ' +
        ('JOIN unnest($2::text[], $3::text[]) WITH ORDINALITY AS ' +
          'requested(namespace, name, position) ') +
        ('ON table_namespace = requested.namespace AND table_name = ' +
          'requested.name ') +
        'WHERE catalog_name = $1' +
        this.objectFilter('table') +
        (lock
          ? ' ORDER BY table_namespace COLLATE "C", table_name COLLATE ' +
            '"C" FOR UPDATE OF iceberg_tables'
          : ''),
      [this.name, keys.map((key) => key[1]), keys.map((key) => key[2])],
    );
    const locations: (string | undefined)[] = Array.from({
      length: keys.length,
    });
    for (const row of rows) {
      const location = string(row.metadata_location, 'metadata location');
      if (!location) {
        throw new IcebergError(
          'INVALID_METADATA',
          'Empty PostgreSQL catalog metadata pointer',
        );
      }
      const position = Number(row.position);
      if (
        !Number.isSafeInteger(position) ||
        position < 0 ||
        position >= keys.length ||
        locations[position] !== undefined
      ) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Invalid PostgreSQL transaction table position',
        );
      }
      locations[position] = location;
    }
    return locations;
  }
  private async loadTransactionTables(tables: readonly TransactionTable[]) {
    const { openStoredLocalTable } = await import(
      '../../../table/local-table.js'
    );
    const locations = await this.transactionLocations(
      this.pool,
      tables.map(({ key }) => key),
    );
    return Promise.all(
      tables.map(async ({ key, store }, index) => {
        const location = locations[index];
        if (location === undefined) {
          throw new IcebergError(
            'CATALOG_NOT_FOUND',
            'No such PostgreSQL table ' + key.slice(1).join('.'),
          );
        }
        try {
          const table = await openStoredLocalTable(store, {
            state: await readTableMetadata(this.io, location),
            location,
            version: metastoreMetadataVersion(location),
          });
          return { key, store, table };
        } catch (error) {
          if (
            hasErrorCode(error, 'ENOENT') &&
            (await this.pointer(key, 'table')) !== location
          ) {
            throw new CommitConflictError(
              'Table metadata changed while loading the PostgreSQL ' +
                'transaction: ' +
                key.slice(1).join('.'),
            );
          }
          throw error;
        }
      }),
    );
  }
  private async commitTransactionPointers(
    expected: readonly TransactionPointer[],
    updates: readonly TransactionPointerUpdate[],
  ): Promise<void> {
    const receipts = updates.map((update) => ({
      ...update,
      policy: commitStatusPolicy(update),
    }));
    try {
      await this.updateTransactionPointers(expected, updates);
    } catch (error) {
      if (!(error instanceof PostgreSQLTransactionUnknownError)) {
        throw error;
      }
      const observed = await Promise.all(
        receipts.map(({ key, location, policy }) =>
          checkCommitStatus(policy, () =>
            this.publishedMetadata(key, 'table', location),
          ),
        ),
      );
      if (!observed.every((status) => 'value' in status)) {
        throw error;
      }
    }
  }
  private async updateTransactionPointers(
    expected: readonly TransactionPointer[],
    updates: readonly TransactionPointerUpdate[],
  ): Promise<void> {
    await transaction(
      this.pool,
      async (client) => {
        if (this.managesMetadataCleanup) {
          await client.query('LOCK TABLE iceberg_tables IN ROW EXCLUSIVE MODE');
          for (const { location, expected, change, metadata } of updates) {
            await this.assertCleanupReferences(
              client,
              [location, ...(expected === undefined ? [] : [expected])],
              change?.after ?? metadata,
            );
          }
        }
        const current = await this.transactionLocations(
          client,
          expected.map(({ key }) => key),
          true,
        );
        for (const [index, { key, location }] of expected.entries()) {
          if (current[index] !== location) {
            throw new CommitConflictError(
              'Table metadata changed during the PostgreSQL transaction: ' +
                key.slice(1).join('.'),
            );
          }
        }
        const replacements = updates.filter(
          (update) => update.expected !== undefined,
        );
        if (replacements.length) {
          const { rowCount } = await client.query(
            'UPDATE iceberg_tables SET metadata_location = ' +
              'updates.location, previous_metadata_location = ' +
              'updates.expected ' +
              ('FROM unnest($2::text[], $3::text[], $4::text[], $5::text[]) ' +
                'AS updates(namespace, name, expected, location) ') +
              ('WHERE catalog_name = $1 AND table_namespace = ' +
                'updates.namespace AND table_name = updates.name ') +
              'AND metadata_location = updates.expected' +
              this.objectFilter('table'),
            [
              this.name,
              replacements.map(({ key }) => key[1]),
              replacements.map(({ key }) => key[2]),
              replacements.map((update) => update.expected),
              replacements.map(({ location }) => location),
            ],
          );
          if (rowCount !== replacements.length) {
            throw new CommitConflictError(
              'Table metadata changed during the PostgreSQL transaction',
            );
          }
        }
        for (const {
          key,
          expected,
          location,
          change,
          tableLocation: finalLocation,
        } of updates) {
          if (expected === undefined) {
            if (this.strictNamespaces) {
              await this.requireNamespace(client, key[1]);
            }
            const typed = this.typedRecords;
            const { rowCount } = await client.query(
              'INSERT INTO iceberg_tables ' +
                '(catalog_name, table_namespace, table_name, ' +
                'metadata_location' +
                (typed ? ', iceberg_type' : '') +
                ') VALUES ($1, $2, $3, $4' +
                (typed ? ', $5' : '') +
                ') ON CONFLICT (catalog_name, table_namespace, table_name) ' +
                'DO NOTHING',
              typed ? [...key, location, 'TABLE'] : [...key, location],
            );
            if (!rowCount) {
              throw new CommitConflictError(
                'PostgreSQL table already exists ' + key.slice(1).join('.'),
                'CATALOG_ALREADY_EXISTS',
              );
            }
          } else if (!change) {
            throw new IcebergError(
              'INTERNAL_ERROR',
              'Missing metadata history for an existing table update',
            );
          }
          const tableLocation = change?.after.location ?? finalLocation;
          if (tableLocation !== undefined) {
            await this.writeTableLocation(client, key, location, tableLocation);
          }
        }
        if (this.managesMetadataCleanup) {
          const history = updates.flatMap(({ change }) =>
            change ? [change] : [],
          );
          if (history.length) {
            await this.enqueueMetadataCleanup(client, history);
          }
        }
      },
      (cause) =>
        new PostgreSQLTransactionUnknownError(
          updates.map(({ location }) => location),
          cause,
        ),
    );
  }
  async transaction(
    ids: readonly TableIdentifier[],
    work: (transaction: PostgreSQLTransaction) => void | Promise<void>,
    options: WriteOptions = {},
  ): Promise<LocalTable[]> {
    const { commitMetastoreTransaction } = await import('../transaction.js');
    return commitMetastoreTransaction(ids, work, options, {
      name: 'PostgreSQL',
      io: this.io,
      key: (id) => this.key(id),
      store: (key) => this.store(key),
      exists: async (key) => (await this.pointer(key, 'table')) !== undefined,
      load: (tables) => this.loadTransactionTables(tables),
      stage: (version, contents, codec, state) =>
        stageMetastoreMetadata(version, contents, codec, state, this.io),
      publish: (expected, updates) =>
        this.commitTransactionPointers(expected, updates),
      isUnknownOutcome: (error) =>
        error instanceof PostgreSQLTransactionUnknownError,
      cleanupHistory: (changes, retained) =>
        this.cleanupMetadataHistory(changes, retained),
    });
  }
  async commitTableMetadataTransaction(
    changes: readonly MetastoreTableMetadataChange[],
    options: Pick<WriteOptions, 'signal'> = {},
  ): Promise<void> {
    const { commitMetastoreMetadataTransaction } = await import(
      '../metadata-transaction.js'
    );
    return commitMetastoreMetadataTransaction(changes, options, {
      name: 'PostgreSQL',
      io: this.io,
      key: (id) => this.key(id),
      store: (key) => this.store(key),
      exists: async (key) => (await this.pointer(key, 'table')) !== undefined,
      load: (tables) => this.loadTransactionTables(tables),
      stage: (version, contents, codec, state) =>
        stageMetastoreMetadata(version, contents, codec, state, this.io),
      publish: (expected, updates) =>
        this.commitTransactionPointers(expected, updates),
      isUnknownOutcome: (error) =>
        error instanceof PostgreSQLTransactionUnknownError,
      cleanupHistory: (history, retained) =>
        this.cleanupMetadataHistory(history, retained),
    });
  }
}
