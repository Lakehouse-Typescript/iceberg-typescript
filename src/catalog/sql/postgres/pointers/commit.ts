import {
  writeTableStorageApproval,
} from '../locations/approved-storage.js';
import {
  movePostgreSQLResourceGrants,
  removePostgreSQLResourceGrants,
} from
  '../authorization/authorization.js';
import { authorizationResourceKey } from '../../../server/authorization.js';
import {
  catalogCommitConflictError,
  catalogLocalCommitUnknownError,
  catalogError,
  hasErrorCode,
} from '../../../errors.js';
import {
  cacheWrittenTableMetadata,
  readTableMetadata,
} from '../../../../table/local/metadata-cache.js';
import {
  LocalCommitUnknownError,
  type metadataCodec,
} from '../../../../table/local/metadata.js';
import type { TableMetadata } from '../../../../metadata/index.js';
import {
  encodeMetastoreObject,
  isTableMetadata,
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
import type {
  TableIdentifier,
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from '../../../types.js';
import { cleanupFiles } from '../../../../io/files/file-io.js';
import {
  tableKey,
  transaction,
} from '../database.js';
import type {
  CatalogObjectKind,
  PostgreSQLClient,
  TableKey,
} from '../database.js';
import type { LocalTableCommitStore } from '../../../../table/local-table.js';
import { commitStatusPolicy } from '../../../../commit/status.js';
import { PostgreSQLCatalogPointerInserts } from './inserts.js';
import { validateTablePaths } from '../../locations/table-paths.js';

export class PostgreSQLCatalogCommitPointers
  extends PostgreSQLCatalogPointerInserts
{
  async commitTableMetadata(
    id: TableIdentifier,
    expectedMetadataLocation: string,
    metadata: TableMetadata,
    options?: TableMetadataCommitOptions,
  ): Promise<TableMetadataCommitResult> {
    const key = this.key(id);
    const { commitTableMetadata: commitMetadata } =
      await import('../../transactions/commit-metadata.js');
    return commitMetadata(
      this.store(key),
      expectedMetadataLocation,
      metadata,
      options,
    );
  }

  private async publishTablePointer(
    key: TableKey,
    expected: string,
    location: string,
    state: TableMetadata,
    previous?: TableMetadata,
    previousMetadata?: TableMetadata,
  ): Promise<void> {
    const allowStableTableLocation = previous?.location === state.location ||
      previousMetadata?.location === state.location;
    if (!this.managesMetadataCleanup) {
      return transaction(
        this.pool,
        async (client) => {
          await this.swapPointer(
            key,
            'table',
            expected,
            location,
            client,
            state.location,
            allowStableTableLocation,
          );
        },
        (cause) => catalogLocalCommitUnknownError(location, cause),
      );
    }
    await transaction(
      this.pool,
      async (client) => {
        await client.query('LOCK TABLE iceberg_tables IN ROW EXCLUSIVE MODE');
        await this.assertCleanupReferences(client, [location, expected], state);
        await this.swapPointer(
          key,
          'table',
          expected,
          location,
          client,
          state.location,
          allowStableTableLocation,
        );
        if (previous) {
          await this.enqueueMetadataCleanup(client, [
            { before: previous, after: state },
          ]);
        }
      },
      (cause) => catalogLocalCommitUnknownError(location, cause),
    );
  }
  protected async publishMetadata(
    version: number,
    contents: string,
    codec: ReturnType<typeof metadataCodec>,
    state: Parameters<typeof stageMetastoreMetadata>[3],
    publish: (
      location: string,
      previousMetadata?: TableMetadata,
    ) => Promise<void>,
    tableKey?: TableKey,
  ): Promise<string> {
    const location = await stageMetastoreMetadata(
      version,
      contents,
      codec,
      state,
      this.io,
      this.warehouse,
    );
    try {
      let previousMetadata: TableMetadata | undefined;
      if (isTableMetadata(state)) {
        if (tableKey) {
          const previousLocation = await this.pointer(tableKey, 'table');
          previousMetadata = previousLocation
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
      await publish(location, previousMetadata);
      if (isTableMetadata(state)) {
        cacheWrittenTableMetadata(this.io, location, state, contents);
      }
    } catch (error) {
      if (!(error instanceof LocalCommitUnknownError)) {
        await cleanupFiles(this.io, [location]);
      }
      throw error;
    }
    return location;
  }
  protected async cleanupMetadataHistory(
    changes: readonly MetadataHistoryChange[],
    states: readonly TableMetadata[],
  ): Promise<void> {
    if (!changes.length) {
      return;
    }
    try {
      const retained = retainedMetadataPaths(states);
      const { local, remote } = await planMetadataRemovals(
        changes,
        retained,
        this.io,
        !this.managesMetadataCleanup,
      );
      if (local.length || remote.length) {
        await transaction(this.pool, async (client) => {
          await client.query('LOCK TABLE iceberg_tables IN SHARE MODE');
          await client.query(
            'LOCK TABLE iceberg_catalog_deleted_tabulars IN SHARE MODE',
          );
          const { rows } = await client.query(
            'SELECT metadata_location, previous_metadata_location FROM ' +
              'iceberg_tables UNION ALL ' +
              'SELECT metadata_location, previous_metadata_location FROM ' +
              'iceberg_catalog_deleted_tabulars',
          );
          addMetadataPointerPaths(retained, rows);
          deleteUnreferencedMetadata(local, retained);
          await deleteUnreferencedRemoteMetadata(this.io, remote, retained);
        });
      }
      if (this.automaticallyDrainsMetadataCleanup) {
        await this.runMetadataCleanup({ limit: 100 });
      }
    } catch {
      // Publication has already committed.
    }
  }
  private async renameTablePointer(
    client: PostgreSQLClient,
    source: TableKey,
    destination: TableKey,
    expectedMetadataLocation?: string,
  ): Promise<boolean> {
    const same = source[1] === destination[1] && source[2] === destination[2];
    if (same || expectedMetadataLocation !== undefined) {
      const { rows: [head] } = await client.query(
        'SELECT metadata_location FROM iceberg_tables WHERE ' +
          tableKey + this.objectFilter('table') + ' FOR UPDATE',
        [...source],
      );
      if (!head) {
        return false;
      }
      if (expectedMetadataLocation !== undefined &&
          head.metadata_location !== expectedMetadataLocation) {
        throw catalogCommitConflictError(
          'Table metadata changed before rename',
        );
      }
    }
    if (same) {
      return true;
    }
    await this.deleteTableLocation(client, destination);
    const { rows } = await client.query(
      'WITH moved AS (' +
        'UPDATE iceberg_tables SET table_namespace = $4, ' +
        'table_name = $5 WHERE ' +
        tableKey +
        this.objectFilter('table') +
        ' RETURNING 1), ' +
        'locations_moved AS (' +
        'UPDATE iceberg_catalog_table_locations SET ' +
        'table_namespace = $4, table_name = $5 WHERE ' +
        tableKey +
        ' AND EXISTS (SELECT 1 FROM moved) RETURNING 1), ' +
        'location_prefixes_moved AS (' +
        'UPDATE iceberg_catalog_table_location_prefixes SET ' +
        'table_namespace = $4, table_name = $5 WHERE ' +
        tableKey +
        ' AND EXISTS (SELECT 1 FROM moved) RETURNING 1), ' +
        'metadata_prefixes_moved AS (' +
        'UPDATE iceberg_catalog_table_metadata_prefixes SET ' +
        'table_namespace = $4, table_name = $5 WHERE ' +
        tableKey +
        ' AND EXISTS (SELECT 1 FROM moved) RETURNING 1) ' +
        'SELECT EXISTS (SELECT 1 FROM moved) AS moved, ' +
        '(SELECT count(*) FROM locations_moved) AS locations, ' +
        '(SELECT count(*) FROM location_prefixes_moved) ' +
        'AS location_prefixes, ' +
        '(SELECT count(*) FROM metadata_prefixes_moved) ' +
        'AS metadata_prefixes',
      [...source, destination[1], destination[2]],
    );
    return rows[0]?.moved === true;
  }

  private async renameOtherPointer(
    client: PostgreSQLClient,
    source: TableKey,
    destination: TableKey,
    kind: CatalogObjectKind,
  ): Promise<boolean> {
    const { rowCount } = await client.query(
      'UPDATE iceberg_tables SET table_namespace = $4, ' +
        'table_name = $5 WHERE ' +
        tableKey +
        this.objectFilter(kind),
      [...source, destination[1], destination[2]],
    );
    return Boolean(rowCount);
  }

  protected async renameObject(
    from: TableIdentifier,
    to: TableIdentifier,
    kind: CatalogObjectKind,
    signal?: AbortSignal,
    approved?: TableMetadataCommitResult,
    moveResourceGrants = false,
    expectedMetadataLocation = approved?.metadataLocation,
  ): Promise<void> {
    signal?.throwIfAborted();
    const source = this.key(from);
    const destination = this.key(to);
    await this.changeNamespace(
      [source[1], destination[1]],
      async (client) => {
        if (
          (this.strictNamespaces || approved) &&
          source[1] !== destination[1]
        ) {
          await this.requireNamespace(client, destination[1]);
        }
        try {
          const moved = kind === 'table'
            ? await this.renameTablePointer(
              client, source, destination, expectedMetadataLocation,
            )
            : await this.renameOtherPointer(client, source, destination, kind);
          if (!moved) {
            throw catalogError(
              'CATALOG_NOT_FOUND',
              'No such PostgreSQL ' + kind + ' ' + source.slice(1).join('.'),
            );
          }
          if (source[1] === destination[1] && source[2] === destination[2]) {
            return;
          }
          if (approved) {
            await writeTableStorageApproval(
              client, destination, approved.metadata,
            );
          }
          if (moveResourceGrants) {
            await movePostgreSQLResourceGrants(
              client,
              this.name,
              authorizationResourceKey({ type: kind, identifier: from }),
              authorizationResourceKey({ type: kind, identifier: to }),
            );
          }
          if (kind === 'table') {
            // Clear the dirty marker written by the table-location trigger.
            await client.query(
              'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
                tableKey,
              destination,
            );
          }
        } catch (error) {
          if (hasErrorCode(error, '23505')) {
            throw catalogCommitConflictError(
              'PostgreSQL table or view already exists ' +
                destination.slice(1).join('.'),
              'CATALOG_ALREADY_EXISTS',
            );
          }
          throw error;
        }
      },
      {
        lockMode: kind === 'table' ? 'shared' : 'exclusive',
        ...(signal && { signal }),
      },
    );
  }
  protected async dropObject(
    id: TableIdentifier,
    kind: CatalogObjectKind,
    signal?: AbortSignal,
    removeResourceGrants = false,
  ): Promise<boolean> {
    signal?.throwIfAborted();
    const key = this.key(id);
    return transaction(this.pool, async (client) => {
      const { rowCount } = await client.query(
        'DELETE FROM iceberg_tables WHERE ' +
          tableKey +
          this.objectFilter(kind),
        key,
      );
      if (rowCount && kind === 'table') {
        await this.deleteTableLocation(client, key);
      }
      if (rowCount && removeResourceGrants) {
        await removePostgreSQLResourceGrants(
          client,
          this.name,
          authorizationResourceKey({ type: kind, identifier: id }),
        );
      }
      return !!rowCount;
    }, undefined, signal);
  }
  protected writeObjectMetadata(
    version: number,
    metadata: Parameters<typeof stageMetastoreMetadata>[3],
    publish: (location: string) => Promise<void>,
  ): Promise<string> {
    const { contents, codec } = encodeMetastoreObject(
      metadata,
      this.storage !== undefined,
    );
    return this.publishMetadata(version, contents, codec, metadata, publish);
  }

  protected store(key: TableKey): LocalTableCommitStore {
    return {
      ...(this.storage && { io: this.storage }),
      load: () => this.loadVersion(key),
      commit: async (
        expected,
        version,
        contents,
        codec,
        state,
        previous,
        beforeCommit,
      ) => {
        const policy = commitStatusPolicy(previous ?? state);
        const location = await this.publishMetadata(
          version,
          contents,
          codec,
          state,
          async (location, previousMetadata) => {
            await beforeCommit?.();
            await this.confirmPublication(key, 'table', location, policy, () =>
              this.publishTablePointer(
                key,
                expected,
                location,
                state,
                previous,
                previousMetadata,
              ),
            );
          },
          key,
        );
        if (previous) {
          await this.cleanupMetadataHistory(
            [{ before: previous, after: state }],
            [state],
          );
        }
        return location;
      },
    };
  }
}

