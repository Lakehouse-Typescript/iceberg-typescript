import { IcebergError, hasErrorCode } from '../../../errors.js';
import {
  CommitConflictError,
  LocalCommitUnknownError,
  type metadataCodec,
} from '../../../table/local/metadata.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import {
  checkCommitStatus,
  commitStatusPolicy,
} from '../../../commit/status.js';
import type { CommitStatusPolicy } from '../../../commit/status.js';
import { parseMetadata, string } from '../../../metadata/index.js';
import type { TableMetadata } from '../../../metadata/index.js';
import {
  readMetastorePointer,
  metastoreMetadataVersion,
  encodeMetastoreObject,
  stageMetastoreMetadata,
} from '../metadata.js';
import { initializeFunctionRelation } from '../function.js';
import {
  assertLocalMetadataPresent,
  canCleanRemoteMetadata,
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
  isRemoteMetastorePath,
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
import { cleanupFiles } from '../../../io/file-io.js';
import {
  tableKey,
  objectRelation,
  transaction,
  assertPostgresCleanupClaims,
  postgresCleanupExists,
  postgresCleanupQueue,
  queuePostgresMetadataCleanup,
} from './common.js';
import type {
  TableKey, CatalogObjectKind, PostgreSQLQueries,
} from './common.js';
import { PostgreSQLCatalogNamespaces } from './namespaces.js';

export class PostgreSQLCatalogPointers extends PostgreSQLCatalogNamespaces {
  protected managesMetadataCleanup = false;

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
      postgresCleanupQueue(this.pool, this.name), this.io, options,
    );
  }

  protected async assertCleanupReferences(
    client: PostgreSQLQueries,
    locations: string[],
    state?: TableMetadata,
  ): Promise<void> {
    await assertPostgresCleanupClaims(
      client, metadataReferences(locations, state),
    );
  }

  protected async enqueueMetadataCleanup(
    client: PostgreSQLQueries,
    changes: readonly MetadataHistoryChange[],
  ): Promise<void> {
    await queuePostgresMetadataCleanup(
      client, metadataCleanupCandidates(this.name, changes),
    );
  }

  protected async pointer(
    key: TableKey,
    kind: CatalogObjectKind,
  ): Promise<string | undefined> {
    if (kind === 'function' && !(await this.hasFunctionRelation(this.pool))) {
      return;
    }
    const { rows } = await this.pool.query(
      `SELECT metadata_location FROM ${objectRelation(kind)} WHERE ` +
        tableKey +
        this.objectFilter(kind),
      key,
    );
    const [row] = rows;
    if (!row) {
      return;
    }
    const location = string(row.metadata_location, 'metadata location');
    if (!location) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Empty PostgreSQL catalog metadata pointer',
      );
    }
    return location;
  }

  protected async publishedMetadata(
    key: TableKey,
    kind: CatalogObjectKind,
    location: string,
  ): Promise<true | undefined> {
    const { rows } = await this.pool.query(
      `SELECT metadata_location, previous_metadata_location FROM ${
        objectRelation(kind)} WHERE ` +
        tableKey +
        this.objectFilter(kind),
      key,
    );
    const [row] = rows;
    if (!row) {
      return;
    }
    if (
      row.metadata_location === location ||
      row.previous_metadata_location === location
    ) {
      return true;
    }
    if (kind === 'table') {
      const current = parseMetadata(
        await this.io.read(string(row.metadata_location, 'metadata location')),
      );
      if (
        current['metadata-log']?.some(
          (entry) => entry['metadata-file'] === location,
        )
      ) {
        return true;
      }
    }
  }

  protected async confirmPublication(
    key: TableKey,
    kind: CatalogObjectKind,
    location: string,
    policy: CommitStatusPolicy,
    publish: () => Promise<void>,
  ): Promise<void> {
    try {
      await publish();
    } catch (error) {
      if (!(error instanceof LocalCommitUnknownError)) {
        throw error;
      }
      const status = await checkCommitStatus(policy, () =>
        this.publishedMetadata(key, kind, location),
      );
      if (!('value' in status)) {
        throw error;
      }
    }
  }

  async tableExists(id: TableIdentifier): Promise<boolean> {
    return (await this.pointer(this.key(id), 'table')) !== undefined;
  }

  async viewExists(id: TableIdentifier): Promise<boolean> {
    await this.requireViewSupport();
    return (await this.pointer(this.key(id), 'view')) !== undefined;
  }

  protected async readMetadata<T>(
    key: TableKey,
    kind: CatalogObjectKind,
    read: (io: FileIO, location: string) => Promise<T>,
  ): Promise<{ metadata: T; metadataLocation: string }> {
    return readMetastorePointer(
      await this.pointer(key, kind),
      () => this.pointer(key, kind),
      (location) => read(this.io, location),
      'No such PostgreSQL ' + kind + ' ' + key.slice(1).join('.'),
    );
  }

  private async loadVersion(key: TableKey): Promise<LocalTableVersion> {
    const { metadata: state, metadataLocation: location } =
      await this.readMetadata(key, 'table', readTableMetadata);
    return { state, location, version: metastoreMetadataVersion(location) };
  }

  protected async swapPointer(
    key: TableKey,
    kind: CatalogObjectKind,
    expected: string,
    location: string,
    client: PostgreSQLQueries = this.pool,
  ): Promise<void> {
    let changed: number | null;
    try {
      ({ rowCount: changed } = await client.query(
        'UPDATE ' +
          `${objectRelation(kind)}` +
          ' SET metadata_location = $5, previous_metadata_location = $4 ' +
          'WHERE ' +
          tableKey +
          ' AND metadata_location = $4' +
          this.objectFilter(kind),
        [...key, expected, location],
      ));
    } catch (error) {
      if (client === this.pool) {
        throw new LocalCommitUnknownError(location, error);
      }
      throw error;
    }
    if (changed === 0) {
      throw new CommitConflictError(
        kind === 'view' ? 'View metadata changed during the commit' : undefined,
      );
    }
    if (changed !== 1) {
      throw new LocalCommitUnknownError(
        location,
        new IcebergError(
          'INTERNAL_ERROR',
          'Unexpected PostgreSQL update row count',
        ),
      );
    }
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
                key, expected, location, state, previous,
              ),
            );
          },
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

  commitTableMetadata(
    id: TableIdentifier,
    expectedMetadataLocation: string,
    metadata: TableMetadata,
    options?: TableMetadataCommitOptions,
  ): Promise<TableMetadataCommitResult> {
    return commitMetadata(
      this.store(this.key(id)),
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
      return this.swapPointer(key, 'table', expected, location);
    }
    await transaction(
      this.pool,
      async (client) => {
        await client.query('LOCK TABLE iceberg_tables IN ROW EXCLUSIVE MODE');
        await this.assertCleanupReferences(client, [location, expected], state);
        await this.swapPointer(key, 'table', expected, location, client);
        if (previous) {
          await this.enqueueMetadataCleanup(client, [
            { before: previous, after: state },
          ]);
        }
      },
      (cause) => new LocalCommitUnknownError(location, cause),
    );
  }

  protected async publishMetadata(
    version: number,
    contents: string,
    codec: ReturnType<typeof metadataCodec>,
    state: Parameters<typeof stageMetastoreMetadata>[3],
    publish: (location: string) => Promise<void>,
  ): Promise<string> {
    const location = await stageMetastoreMetadata(
      version,
      contents,
      codec,
      state,
      this.io,
    );
    try {
      await publish(location);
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
        changes, retained, this.io, !this.managesMetadataCleanup,
      );
      if (!local.length && !remote.length) {
        return;
      }
      await transaction(this.pool, async (client) => {
        await client.query('LOCK TABLE iceberg_tables IN SHARE MODE');
        const { rows } = await client.query(
          'SELECT metadata_location, previous_metadata_location FROM ' +
            'iceberg_tables',
        );
        addMetadataPointerPaths(retained, rows);
        deleteUnreferencedMetadata(local, retained);
        await deleteUnreferencedRemoteMetadata(this.io, remote, retained);
      });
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
    await this.confirmPublication(key, kind, location, policy, () =>
      this.changeNamespace(async (client) => {
        if (this.strictNamespaces) {
          await this.requireNamespace(client, key[1]);
        }
        if (registering) {
          await client.query('LOCK TABLE iceberg_tables IN ROW EXCLUSIVE MODE');
          const managed =
            this.managesMetadataCleanup || await postgresCleanupExists(client);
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
        }
        const typed = this.typedRecords && kind !== 'function';
        const { rowCount } = await client.query(
          `INSERT INTO ${objectRelation(
            kind)
            } (catalog_name, table_namespace, table_name, metadata_location` +
            (typed
              ? ', iceberg_type) VALUES ($1, $2, $3, $4, $5)'
              : ') VALUES ($1, $2, $3, $4)') +
            (' ON CONFLICT (catalog_name, table_namespace, table_name) DO ' +
              'NOTHING'),
          typed ? [...key, location, kind.toUpperCase()] : [...key, location],
        );
        if (!rowCount) {
          throw new CommitConflictError(
            'PostgreSQL ' +
              (kind === 'function' ? 'function' : 'table or view') +
              ' already exists ' +
              key.slice(1).join('.'),
            'CATALOG_ALREADY_EXISTS',
          );
        }
      }, location),
    );
  }

  protected async renameObject(
    from: TableIdentifier,
    to: TableIdentifier,
    kind: CatalogObjectKind,
  ): Promise<void> {
    const source = this.key(from);
    const destination = this.key(to);
    await this.changeNamespace(async (client) => {
      if (this.strictNamespaces) {
        await this.requireNamespace(client, destination[1]);
      }
      try {
        const { rowCount } = await client.query(
          'UPDATE iceberg_tables SET table_namespace = $4, table_name = ' +
            '$5 WHERE ' +
            tableKey +
            this.objectFilter(kind),
          [...source, destination[1], destination[2]],
        );
        if (!rowCount) {
          throw new IcebergError(
            'CATALOG_NOT_FOUND',
            'No such PostgreSQL ' + kind + ' ' + source.slice(1).join('.'),
          );
        }
      } catch (error) {
        if (hasErrorCode(error, '23505')) {
          throw new CommitConflictError(
            'PostgreSQL table or view already exists ' +
              destination.slice(1).join('.'),
            'CATALOG_ALREADY_EXISTS',
          );
        }
        throw error;
      }
    });
  }

  protected async dropObject(
    id: TableIdentifier,
    kind: CatalogObjectKind,
  ): Promise<boolean> {
    const { rowCount } = await this.pool.query(
      'DELETE FROM iceberg_tables WHERE ' + tableKey + this.objectFilter(kind),
      this.key(id),
    );
    return !!rowCount;
  }

  protected writeObjectMetadata(
    version: number,
    metadata: Parameters<typeof stageMetastoreMetadata>[3],
    publish: (location: string) => Promise<void>,
  ): Promise<string> {
    const { contents, codec } = encodeMetastoreObject(
      metadata, this.storage !== undefined,
    );
    return this.publishMetadata(
      version,
      contents,
      codec,
      metadata,
      publish,
    );
  }
}
