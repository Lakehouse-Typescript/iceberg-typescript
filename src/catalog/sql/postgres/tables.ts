import { IcebergError, hasErrorCode } from '../../../errors.js';
import {
  CommitConflictError,
  metadataCodec,
} from '../../../table/local/metadata.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import type { LocalTransaction } from '../../../table/local/transaction.js';
import {
  checkCommitStatus,
  commitStatusPolicy,
} from '../../../commit/status.js';
import { string } from '../../../metadata/index.js';
import type { Schema } from '../../../metadata/index.js';
import {
  loadMetastoreTable,
  metastoreMetadataVersion,
  stageMetastoreMetadata,
} from '../metadata.js';
import type {
  MetastoreTableTransactionMode,
  TransactionPointer,
  TransactionPointerUpdate,
  TransactionTable,
} from '../transaction.js';
import type { TableIdentifier } from '../../types.js';
import {
  metastoreDirectory,
  metastoreObjectLocation,
} from '../location.js';
import { isTablePurge, purgeMetastoreTable } from '../purge.js';
import type { purgeMetadataReferences, TableDropOptions } from '../purge.js';
import type { LocalTable } from '../../../table/local-table.js';
import type { WriteOptions } from '../../../write/control.js';
import {
  PostgreSQLTransactionUnknownError,
  tableKey,
  registeredLocation,
  transaction,
} from './common.js';
import type {
  PostgreSQLQueries,
  PostgreSQLCreateTableOptions,
  PostgreSQLTransaction,
  TableKey,
} from './common.js';
import { PostgreSQLCatalogPointers } from './pointers.js';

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

async function hasSharedPurgeMetadata(
  client: PostgreSQLQueries,
  references: ReturnType<typeof purgeMetadataReferences>,
): Promise<boolean> {
  const exact = await client.query(
    'SELECT 1 FROM iceberg_tables WHERE metadata_location = ANY($1) ' +
      'OR previous_metadata_location = ANY($1) LIMIT 1',
    [references.locations],
  );
  if (exact.rows.length) {
    return true;
  }
  if (!references.checkLocal && !references.remotePaths.length) {
    return false;
  }

  await client.query(
    'DECLARE iceberg_purge_pointers NO SCROLL CURSOR FOR ' +
      'SELECT metadata_location, previous_metadata_location ' +
      'FROM iceberg_tables WHERE ' + purgeAliasCandidate('metadata_location') +
      ' OR ' + purgeAliasCandidate('previous_metadata_location'),
    [references.remotePaths, references.checkLocal],
  );
  for (;;) {
    const { rows } = await client.query(
      'FETCH FORWARD 128 FROM iceberg_purge_pointers',
    );
    if (references.shares(rows)) {
      return true;
    }
    if (rows.length < 128) {
      return false;
    }
  }
}

export class PostgreSQLCatalogTables extends PostgreSQLCatalogPointers {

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
    const { openStoredLocalTable } =
      await import('../../../table/local-table.js');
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
          for (const { location, expected, change } of updates) {
            await this.assertCleanupReferences(
              client, [location, expected], change.after,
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
            updates.map(({ key }) => key[1]),
            updates.map(({ key }) => key[2]),
            updates.map((update) => update.expected),
            updates.map(({ location }) => location),
          ],
        );
        if (rowCount !== updates.length) {
          throw new CommitConflictError(
            'Table metadata changed during the PostgreSQL transaction',
          );
        }
        if (this.managesMetadataCleanup) {
          await this.enqueueMetadataCleanup(
            client, updates.map(({ change }) => change),
          );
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
    const { commitMetastoreTransaction } =
      await import('../transaction.js');
    return commitMetastoreTransaction(ids, work, options, {
      name: 'PostgreSQL',
      io: this.io,
      key: (id) => this.key(id),
      store: (key) => this.store(key),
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

  async createTable(
    id: TableIdentifier,
    schema: Schema,
    options: PostgreSQLCreateTableOptions & Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    options.signal?.throwIfAborted();
    const key = this.key(id);
    const { location: custom, signal, ...settings } = options;
    const root = metastoreObjectLocation(
      this.warehouse, id, this.storage !== undefined, custom,
    );
    const { openStoredLocalTable, prepareLocalTableMetadata } =
      await import('../../../table/local-table.js');
    const { state, contents } = prepareLocalTableMetadata(
      root, schema, settings,
    );
    const policy = commitStatusPolicy(state);
    const location = await this.publishMetadata(
      0,
      contents,
      metadataCodec(state.properties),
      state,
      async (location) => {
        signal?.throwIfAborted();
        await this.insert(key, 'table', location, policy);
      },
    );
    return openStoredLocalTable(this.store(key), {
      location,
      state,
      version: 0,
    });
  }

  createTransaction(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: PostgreSQLCreateTableOptions = {},
    writeOptions: WriteOptions = {},
  ): Promise<LocalTable> {
    return this.replacement(id, schema, work, options, writeOptions, 'create');
  }

  replaceTransaction(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: PostgreSQLCreateTableOptions = {},
    writeOptions: WriteOptions = {},
  ): Promise<LocalTable> {
    return this.replacement(id, schema, work, options, writeOptions, 'replace');
  }

  createOrReplaceTransaction(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: PostgreSQLCreateTableOptions = {},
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
    options: PostgreSQLCreateTableOptions,
    writeOptions: WriteOptions,
    mode: MetastoreTableTransactionMode,
  ): Promise<LocalTable> {
    const key = this.key(id);
    const store = this.store(key);
    const { commitMetastoreReplacement } =
      await import('../transaction.js');
    return commitMetastoreReplacement(
      {
        store,
        warehouse: this.warehouse,
        identifier: id,
        name: 'PostgreSQL',
        customStorage: this.storage !== undefined,
        mode,
        tableExists: () => this.pointer(key, 'table'),
        viewExists: () => this.typedRecords
          ? this.pointer(key, 'view')
          : undefined,
        publishCreate: (commit, beforeCommit) =>
          this.publishMetadata(
            commit.version,
            commit.contents,
            commit.codec,
            commit.state,
            async (path) => {
              await beforeCommit();
              await this.insert(
                key,
                'table',
                path,
                commitStatusPolicy(commit.state),
              );
            },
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
    const key = this.key(id);
    const location = registeredLocation(
      metadataLocation,
      this.storage !== undefined,
    );
    const state = await readTableMetadata(this.io, location);
    metastoreDirectory(state.location, this.storage !== undefined);
    await this.insert(
      key, 'table', location, commitStatusPolicy(state), true, state,
    );
    const { openStoredLocalTable } =
      await import('../../../table/local-table.js');
    return openStoredLocalTable(this.store(key), {
      location,
      state,
      version: metastoreMetadataVersion(location),
    });
  }

  renameTable(from: TableIdentifier, to: TableIdentifier): Promise<void> {
    return this.renameObject(from, to, 'table');
  }

  async dropTable(
    id: TableIdentifier,
    options: TableDropOptions = false,
  ): Promise<boolean> {
    if (!isTablePurge(options)) {
      return this.dropObject(id, 'table');
    }
    const key = this.key(id);
    const location = await this.pointer(key, 'table');
    if (!location) {
      return false;
    }
    return purgeMetastoreTable(this.io, location, options, (references) =>
      transaction(this.pool, async (client) => {
        const { rowCount } = await client.query(
          'DELETE FROM iceberg_tables WHERE ' +
            tableKey +
            ' AND metadata_location = $4' +
            this.objectFilter('table'),
          [...key, location],
        );
        if (!rowCount) {
          throw new CommitConflictError('Table metadata changed before purge');
        }
        return references
          ? hasSharedPurgeMetadata(client, references())
          : false;
      }),
    );
  }
}
