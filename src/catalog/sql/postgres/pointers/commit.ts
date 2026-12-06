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
import {
  commitTableMetadata as commitMetadata,
} from '../../transactions/commit-metadata.js';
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
  commitTableMetadata(
    id: TableIdentifier,
    expectedMetadataLocation: string,
    metadata: TableMetadata,
    options?: TableMetadataCommitOptions,
  ): Promise<TableMetadataCommitResult> {
    const key = this.key(id);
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
  ): Promise<{ moved: boolean; deleted: boolean }> {
    await this.deleteTableLocation(client, destination);
    const { rows } = await client.query(
      'WITH deleted AS MATERIALIZED (' +
        'SELECT EXISTS (SELECT 1 FROM iceberg_catalog_deleted_tabulars ' +
        'WHERE catalog_name = $1 AND table_namespace = $4 AND ' +
        'table_name = $5) AS found), ' +
        'moved AS (' +
        'UPDATE iceberg_tables SET table_namespace = $4, ' +
        'table_name = $5 WHERE ' +
        tableKey +
        this.objectFilter('table') +
        ' AND NOT (SELECT found FROM deleted) ' +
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
        '(SELECT found FROM deleted) AS deleted, ' +
        '(SELECT count(*) FROM locations_moved) AS locations, ' +
        '(SELECT count(*) FROM location_prefixes_moved) ' +
        'AS location_prefixes, ' +
        '(SELECT count(*) FROM metadata_prefixes_moved) ' +
        'AS metadata_prefixes',
      [...source, destination[1], destination[2]],
    );
    return {
      moved: rows[0]?.moved === true,
      deleted: rows[0]?.deleted === true,
    };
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
  ): Promise<void> {
    signal?.throwIfAborted();
    const source = this.key(from);
    const destination = this.key(to);
    await this.changeNamespace(
      [source[1], destination[1]],
      async (client) => {
        if (
          this.strictNamespaces &&
          source[1] !== destination[1]
        ) {
          await this.requireNamespace(client, destination[1]);
        }
        if (kind !== 'table') {
          const deleted = await client.query(
            'SELECT 1 FROM iceberg_catalog_deleted_tabulars WHERE ' +
              'catalog_name = $1 AND table_namespace = $2 AND ' +
              'table_name = $3',
            destination,
          );
          if (deleted.rows.length) {
            throw catalogCommitConflictError(
              'A deleted catalog object already uses ' +
                destination.slice(1).join('.'),
              'CATALOG_ALREADY_EXISTS',
            );
          }
        }
        try {
          let moved: boolean;
          if (kind === 'table') {
            const result = await this.renameTablePointer(
              client, source, destination,
            );
            if (result.deleted) {
              throw catalogCommitConflictError(
                'A deleted catalog object already uses ' +
                  destination.slice(1).join('.'),
                'CATALOG_ALREADY_EXISTS',
              );
            }
            moved = result.moved;
            if (moved) {
              // The update trigger writes the dirty marker in this statement.
              // Clear it in a following statement within the same transaction.
              await client.query(
                'DELETE FROM iceberg_catalog_table_location_dirty WHERE ' +
                  tableKey,
                destination,
              );
            }
          } else {
            moved = await this.renameOtherPointer(
              client, source, destination, kind,
            );
          }
          if (!moved) {
            throw catalogError(
              'CATALOG_NOT_FOUND',
              'No such PostgreSQL ' + kind + ' ' + source.slice(1).join('.'),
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

