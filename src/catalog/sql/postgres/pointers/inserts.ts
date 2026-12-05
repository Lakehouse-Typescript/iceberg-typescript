import { catalogCommitConflictError } from '../../../errors.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import type { CommitStatusPolicy } from '../../../../commit/status.js';
import type { TableMetadata } from '../../../../metadata/index.js';
import {
  functionRelation,
  initializeFunctionRelation,
} from '../../catalog/function.js';
import {
  assertLocalMetadataPresent,
  canCleanRemoteMetadata,
} from '../../maintenance/retention.js';
import { isRemoteMetastorePath } from '../../locations/location.js';
import {
  objectRelation,
  postgresCleanupExists,
  tableKey,
} from '../database.js';
import type {
  CatalogObjectKind,
  PostgreSQLClient,
  TableKey,
} from '../database.js';
import { PostgreSQLCatalogPathGuard } from '../security/path-guard.js';

export class PostgreSQLCatalogPointerInserts
  extends PostgreSQLCatalogPathGuard
{
  protected async insert(
    key: TableKey,
    kind: CatalogObjectKind,
    location: string,
    policy: CommitStatusPolicy,
    registering = false,
    state?: TableMetadata,
    overwrite = false,
    signal?: AbortSignal,
  ): Promise<void> {
    signal?.throwIfAborted();
    let createdFunctionRelation = false;
    await this.confirmPublication(key, kind, location, policy, async () => {
      await this.changeNamespace([key[1]], async (client) => {
        signal?.throwIfAborted();
        createdFunctionRelation = await this.prepareInsert(
          client, key, kind, location, registering, state,
        );
        if (overwrite && kind === 'table') {
          const { rowCount } = await client.query(
            'UPDATE iceberg_tables SET metadata_location = $4, ' +
              'previous_metadata_location = NULL WHERE ' +
              tableKey + this.objectFilter('table'),
            [...key, location],
          );
          if (rowCount) {
            if (state?.location) {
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
            return;
          }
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
      }, {
        metadataLocation: location,
        lockMode: kind === 'table' ? 'shared' : 'exclusive',
        ...(signal && { signal }),
      });
    });
    if (createdFunctionRelation) {
      this.markFunctionRelationAvailable();
    }
  }

  private async prepareInsert(
    client: PostgreSQLClient,
    key: TableKey,
    kind: CatalogObjectKind,
    location: string,
    registering: boolean,
    state?: TableMetadata,
  ): Promise<boolean> {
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
          'A deleted catalog object already uses ' + key.slice(1).join('.'),
          'CATALOG_ALREADY_EXISTS',
        );
      }
    }
    if (registering) {
      await client.query('LOCK TABLE iceberg_tables IN ROW EXCLUSIVE MODE');
      const managed =
        this.managesMetadataCleanup || (await postgresCleanupExists(client));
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
    if (kind !== 'function' || await this.hasFunctionRelation(client)) {
      return false;
    }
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
    return true;
  }
}
