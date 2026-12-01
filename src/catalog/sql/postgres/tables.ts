
import {
  CommitConflictError,
  metadataCodec,
} from '../../../table/local/metadata.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import type { LocalTransaction } from '../../../table/local/transaction.js';
import {
  commitStatusPolicy,
} from '../../../commit/status.js';

import type { Schema, TableMetadata } from '../../../metadata/index.js';
import {
  metastoreMetadataVersion,
} from '../metadata.js';
import type {
  MetastoreTableTransactionMode,
} from '../transaction.js';

import type {
  TableIdentifier,
} from '../../types.js';
import {
  metastoreDirectory,
  metastoreObjectLocation,
} from '../location.js';
import { isTablePurge, purgeMetastoreTable } from '../purge.js';
import type { purgeMetadataReferences, TableDropOptions } from '../purge.js';
import type { LocalTable } from '../../../table/local-table.js';
import type { WriteOptions } from '../../../write/control.js';
import {
  tableKey,
  registeredLocation,
  transaction,
} from './common.js';
import type {
  PostgreSQLQueries,
  PostgreSQLCreateTableOptions,
} from './common.js';

import { PostgreSQLCatalogTableTransactions } from './table-transactions.js';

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

export class PostgreSQLCatalogTables
  extends PostgreSQLCatalogTableTransactions
{

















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
        await this.insert(key, 'table', location, policy, false, state);
      },
    );
    return openStoredLocalTable(this.store(key), {
      location,
      state,
      version: 0,
    });
  }

  async prepareTableMetadata(
    id: TableIdentifier,
    schema: Schema,
    options: PostgreSQLCreateTableOptions = {},
  ): Promise<TableMetadata> {
    const root = metastoreObjectLocation(
      this.warehouse, id, this.storage !== undefined, options.location,
    );
    const { prepareLocalTableMetadata } =
      await import('../../../table/local-table.js');
    return prepareLocalTableMetadata(root, schema, options).state;
  }

  async tableOrViewExists(id: TableIdentifier): Promise<boolean> {
    const { rows } = await this.pool.query(
      'SELECT 1 FROM iceberg_tables WHERE ' + tableKey,
      this.key(id),
    );
    return rows.length !== 0;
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
                false,
                commit.state,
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
        await this.deleteTableLocation(client, key);
        return references
          ? hasSharedPurgeMetadata(client, references())
          : false;
      }),
    );
  }
}
