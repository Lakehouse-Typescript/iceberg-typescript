import {
  catalogLocalCommitUnknownError,
  catalogCommitConflictError,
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
import type { CommitStatusPolicy } from '../../../../commit/status.js';
import type { TableMetadata } from '../../../../metadata/index.js';
import {
  encodeMetastoreObject,
  isTableMetadata,
  stageMetastoreMetadata,
} from '../../catalog/metadata.js';
import {
  functionRelation,
  initializeFunctionRelation,
} from '../../catalog/function.js';
import {
  assertLocalMetadataPresent,
  canCleanRemoteMetadata,
  deleteUnreferencedMetadata,
  deleteUnreferencedRemoteMetadata,
  planMetadataRemovals,
  addMetadataPointerPaths,
  retainedMetadataPaths,
} from '../../maintenance/retention.js';
import type { MetadataHistoryChange } from '../../maintenance/retention.js';
import { isRemoteMetastorePath } from '../../locations/location.js';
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
  objectRelation,
  transaction,
  postgresCleanupExists,
} from '../database.js';
import type { TableKey, CatalogObjectKind } from '../database.js';
import type { LocalTableCommitStore } from '../../../../table/local-table.js';
import { commitStatusPolicy } from '../../../../commit/status.js';
import { PostgreSQLCatalogPathGuard } from '../security/path-guard.js';
import { validateTablePaths } from '../../locations/table-paths.js';

export class PostgreSQLCatalogCommitPointers
  extends PostgreSQLCatalogPathGuard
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
  ): Promise<void> {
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
    publish: (location: string) => Promise<void>,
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
      if (isTableMetadata(state)) {
        if (tableKey) {
          const previousLocation = await this.pointer(tableKey, 'table');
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
      await publish(location);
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
  protected async insert(
    key: TableKey,
    kind: CatalogObjectKind,
    location: string,
    policy: CommitStatusPolicy,
    registering = false,
    state?: TableMetadata,
  ): Promise<void> {
    let createdFunctionRelation = false;
    await this.confirmPublication(key, kind, location, policy, async () => {
      await this.changeNamespace([key[1]], async (client) => {
        if (this.strictNamespaces) {
          await this.requireNamespace(client, key[1]);
        }
        if (kind !== 'function') {
          const deleted = await client.query(
            'SELECT 1 FROM iceberg_catalog_deleted_tabulars WHERE ' +
              'catalog_name = $1 AND table_namespace = $2 AND ' +
              'table_name = $3',
            key,
          );
          if (deleted.rows.length) {
            throw catalogCommitConflictError(
              'A deleted catalog object already uses ' +
                key.slice(1).join('.'),
              'CATALOG_ALREADY_EXISTS',
            );
          }
        }
        if (registering) {
          await client.query('LOCK TABLE iceberg_tables IN ROW EXCLUSIVE MODE');
          const managed =
            this.managesMetadataCleanup ||
            (await postgresCleanupExists(client));
          if (managed) {
            await this.assertCleanupReferences(client, [location], state);
          } else if (isRemoteMetastorePath(location)) {
            if (canCleanRemoteMetadata(this.io)) {
              await readTableMetadata(this.io, location);
            }
          } else if (!this.storage) {
            assertLocalMetadataPresent(location);
          }
        }
        if (kind === 'function' && !(await this.hasFunctionRelation(client))) {
          await client.query(
            "SELECT pg_advisory_xact_lock(hashtext('Iceberg function " +
              "catalog'), hashtext(current_schema()))",
          );
          await client.query(initializeFunctionRelation);
          await client.query(
            'CREATE INDEX IF NOT EXISTS iceberg_functions_root_child ' +
              `ON ${functionRelation} (catalog_name, ` +
              "(split_part(table_namespace, '.', 1)))",
          );
          await client.query(
            'CREATE INDEX IF NOT EXISTS ' +
              'iceberg_functions_namespace_prefix ' +
              `ON ${functionRelation} ` +
              '(catalog_name, table_namespace varchar_pattern_ops)',
          );
          createdFunctionRelation = true;
        }
        const typed = this.typedRecords && kind !== 'function';
        const { rowCount } = await client.query(
          `INSERT INTO ${objectRelation(
            kind,
          )} (catalog_name, table_namespace, table_name, metadata_location` +
            (typed
              ? ', iceberg_type) VALUES ($1, $2, $3, $4, $5)'
              : ') VALUES ($1, $2, $3, $4)') +
            (' ON CONFLICT (catalog_name, table_namespace, table_name) DO ' +
              'NOTHING'),
          typed ? [...key, location, kind.toUpperCase()] : [...key, location],
        );
        if (!rowCount) {
          throw catalogCommitConflictError(
            'PostgreSQL ' +
              (kind === 'function' ? 'function' : 'table or view') +
              ' already exists ' +
              key.slice(1).join('.'),
            'CATALOG_ALREADY_EXISTS',
          );
        }
        if (kind === 'table' && state?.location) {
          await this.writeTableLocation(
            client,
            key,
            location,
            state.location,
            false,
            false,
            true,
            [],
            state['table-uuid'],
          );
        }
      }, location, kind === 'table' ? 'shared' : 'exclusive');
    });
    if (createdFunctionRelation) {
      this.markFunctionRelationAvailable();
    }
  }
  protected async renameObject(
    from: TableIdentifier,
    to: TableIdentifier,
    kind: CatalogObjectKind,
  ): Promise<void> {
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
        const deleted = await client.query(
          'SELECT 1 FROM iceberg_catalog_deleted_tabulars WHERE ' +
            'catalog_name = $1 AND table_namespace = $2 AND table_name = $3',
          destination,
        );
        if (deleted.rows.length) {
          throw catalogCommitConflictError(
            'A deleted catalog object already uses ' +
              destination.slice(1).join('.'),
            'CATALOG_ALREADY_EXISTS',
          );
        }
        try {
          let moved: boolean;
          if (kind === 'table') {
            await this.deleteTableLocation(client, destination);
            const { rows } = await client.query(
              'WITH moved AS (' +
                'UPDATE iceberg_tables SET table_namespace = $4, ' +
                'table_name = $5 WHERE ' +
                tableKey +
                this.objectFilter(kind) +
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
            moved = rows[0]?.moved === true;
          } else {
            const { rowCount } = await client.query(
              'UPDATE iceberg_tables SET table_namespace = $4, ' +
                'table_name = $5 WHERE ' +
                tableKey +
                this.objectFilter(kind),
              [...source, destination[1], destination[2]],
            );
            moved = !!rowCount;
          }
          if (!moved) {
            throw catalogError(
              'CATALOG_NOT_FOUND',
              'No such PostgreSQL ' + kind + ' ' + source.slice(1).join('.'),
            );
          }
          if (kind === 'table') {
            // The index is current, so clear the trigger's dirty marker.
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
      undefined,
      kind === 'table' ? 'shared' : 'exclusive',
    );
  }
  protected async dropObject(
    id: TableIdentifier,
    kind: CatalogObjectKind,
  ): Promise<boolean> {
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
    });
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
          async (location) => {
            await beforeCommit?.();
            await this.confirmPublication(key, 'table', location, policy, () =>
              this.publishTablePointer(
                key,
                expected,
                location,
                state,
                previous,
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

