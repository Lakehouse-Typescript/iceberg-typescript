
import { metadataCodec } from '../../../../table/local/metadata.js';
import {
  catalogCommitConflictError,
  catalogError,
} from '../../../errors.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import { readRegistrationMetadata } from '../../catalog/registration.js';
import { assertCrossNamespaceRenameAllowed } from '../../catalog/rename.js';
import type { LocalTransaction } from '../../../../table/local/transaction.js';
import { commitStatusPolicy } from '../../../../commit/status.js';

import { stringifyIcebergJson } from '../../../../metadata/index.js';
import type { SchemaInput, TableMetadata } from '../../../../metadata/index.js';
import { cloneSchema } from '../../../../metadata/schema/schema.js';
import {
  metastoreMetadataVersion,
} from '../../catalog/metadata.js';
import type {
  MetastoreTableTransactionMode,
} from '../../transactions/transaction.js';

import type {
  CatalogOperationOptions,
  TableIdentifier,
  TableMetadataCommitResult,
  TableRegistrationOptions,
  TableRenameOptions,
} from '../../../types.js';
import {
  assertLocationStrictlyWithinRoot,
  assertLocationWithinRoot,
  isLocationStrictlyWithinRoot,
  isSameLocation,
  metastoreLocation,
  metastoreObjectLocation,
} from '../../locations/location.js';
import { createTableLocation } from '../../locations/create-table-location.js';
import { unregisterTableAtHead } from '../../catalog/unregister.js';
import { removePostgreSQLTableResourceGrants } from './resource-grants.js';
import { isTablePurge, purgeMetastoreTable } from '../../maintenance/purge.js';
import type { TableDropOptions } from '../../maintenance/purge.js';
import type { LocalTable } from '../../../../table/local-table.js';
import type { WriteOptions } from '../../../../write/control.js';
import {
  tableKey, registeredLocation, transaction,
  type PostgreSQLCreateTableOptions,
} from '../database.js';
import { awaitWithSignal } from '../../../../runtime/abort.js';
import {
  unregisteredTableLocationReservationExpiresAtMs,
} from '../../locations/base.js';

import {
  PostgreSQLCatalogDeletedTabulars,
  hasSharedPurgeMetadata,
} from './deleted-tabulars.js';
import { UnverifiedTableLocationsError } from '../../locations/errors.js';

export class PostgreSQLCatalogTables
  extends PostgreSQLCatalogDeletedTabulars
{
  async createTable(
    id: TableIdentifier,
    schema: SchemaInput,
    options: PostgreSQLCreateTableOptions & Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    options.signal?.throwIfAborted();
    if (await this.tableOrViewExists(id)) {
      throw catalogError('CATALOG_ALREADY_EXISTS', 'Table already exists');
    }
    const key = this.key(id);
    const { location: custom, signal, ...settings } = options;
    const { namespaceLocation, root } = await this.resolveCreateTableLocation(
      id, custom,
    );
    await this.assertTableLocationAvailable(id, root, {
      ...(custom === undefined && { namespaceLocation }),
      checkEmpty: custom !== undefined,
      ...(custom !== undefined && { overlapCode: 'INVALID_ARGUMENT' }),
      ...(signal !== undefined && { signal }),
    });
    const { openStoredLocalTable, prepareLocalTableMetadata } =
      await import('../../../../table/local-table.js');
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
      key,
    );
    const table = openStoredLocalTable(this.store(key), {
      location,
      state,
      version: 0,
    });
    return table;
  }

  async prepareTableMetadata(
    id: TableIdentifier,
    schema: SchemaInput,
    options: PostgreSQLCreateTableOptions & { stageCreate?: boolean } = {},
  ): Promise<TableMetadata> {
    const { stageCreate, location, ...metadataOptions } = options;
    const { namespaceLocation, root } = await this.resolveCreateTableLocation(
      id, location, stageCreate,
    );
    await this.assertTableLocationAvailable(id, root, {
      ...(location === undefined && { namespaceLocation }),
      checkEmpty: location !== undefined && !(await this.tableOrViewExists(id)),
      ...(location !== undefined && { overlapCode: 'INVALID_ARGUMENT' }),
    });
    const { prepareLocalTableMetadata } =
      await import('../../../../table/local-table.js');
    const state = prepareLocalTableMetadata(root, schema, metadataOptions)
      .state;
    await this.validateTablePathsAgainstCatalog(state, this.key(id));
    return state;
  }

  async tableOrViewExists(id: TableIdentifier): Promise<boolean> {
    const key = this.key(id);
    const { rows } = await this.pool.query(
      'SELECT 1 FROM iceberg_tables WHERE ' + tableKey + ' LIMIT 1',
      key,
    );
    return rows.length !== 0;
  }

  createTransaction(
    id: TableIdentifier,
    schema: SchemaInput,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: PostgreSQLCreateTableOptions = {},
    writeOptions: WriteOptions = {},
  ): Promise<LocalTable> {
    return this.replacement(id, schema, work, options, writeOptions, 'create');
  }

  replaceTransaction(
    id: TableIdentifier,
    schema: SchemaInput,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: PostgreSQLCreateTableOptions = {},
    writeOptions: WriteOptions = {},
  ): Promise<LocalTable> {
    return this.replacement(id, schema, work, options, writeOptions, 'replace');
  }

  createOrReplaceTransaction(
    id: TableIdentifier,
    schema: SchemaInput,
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
    schema: SchemaInput,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: PostgreSQLCreateTableOptions,
    writeOptions: WriteOptions,
    mode: MetastoreTableTransactionMode,
  ): Promise<LocalTable> {
    const key = this.key(id);
    const namespaceLocation = await this.resolveNamespaceLocation(id);
    const currentMetadataLocation = await this.pointer(key, 'table');
    const currentState = currentMetadataLocation
      ? await readTableMetadata(this.io, currentMetadataLocation)
      : undefined;
    let root: string;
    if (options.location !== undefined) {
      root = metastoreObjectLocation(
        this.warehouse, id, this.storage !== undefined, options.location,
      );
    } else if (currentState) {
      root = currentState.location;
    } else {
      root = metastoreLocation(namespaceLocation, id.name);
    }
    const keepsCurrentLocation = currentState !== undefined &&
      isSameLocation(root, currentState.location);
    await this.assertTableLocationAvailable(id, root, {
      ...(!keepsCurrentLocation && options.location === undefined && {
        namespaceLocation,
      }),
      checkEmpty: options.location !== undefined && !keepsCurrentLocation,
      ...(options.location !== undefined && {
        overlapCode: 'INVALID_ARGUMENT',
      }),
      ...(currentState !== undefined && {
        tableUuid: currentState['table-uuid'],
      }),
      ...(writeOptions.signal !== undefined && {
        signal: writeOptions.signal,
      }),
    });
    const store = this.store(key);
    const { commitMetastoreReplacement } =
      await import('../../transactions/transaction.js');
    return commitMetastoreReplacement(
      {
        store,
        warehouse: this.warehouse,
        defaultLocation: metastoreLocation(namespaceLocation, id.name),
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
            key,
          ),
      },
      cloneSchema(schema),
      work,
      options,
      writeOptions,
    );
  }

  async registerTable(
    id: TableIdentifier,
    metadataLocation: string | URL,
    options: TableRegistrationOptions = {},
  ): Promise<LocalTable> {
    options.signal?.throwIfAborted();
    const key = this.key(id);
    const location = registeredLocation(
      metadataLocation,
      this.storage !== undefined,
    );
    assertLocationWithinRoot(
      this.warehouse, location, 'INVALID_METADATA',
    );
    const state = await readRegistrationMetadata(this.io, location);
    const reservations = await this.pool.query(
      'SELECT catalog_name, table_namespace, table_name, table_location ' +
        'FROM iceberg_catalog_table_location_reservations ' +
        'WHERE catalog_name = $1 AND expires_at_ms = $2',
      [key[0], unregisteredTableLocationReservationExpiresAtMs],
    );
    const { reclaimableTableReservation, registrationRecoverySource } =
      await import('../../locations/unregistered-reservation.js');
    const reclaimReservation = await reclaimableTableReservation(
      reservations.rows,
      state,
      location,
      async (key, tableLocation) => {
        const { rows } = await this.pool.query(
          'SELECT metadata_json FROM ' +
            'iceberg_catalog_table_location_reservations WHERE ' +
            tableKey + ' AND table_location = $4 AND expires_at_ms = $5',
          [
            ...key,
            tableLocation,
            unregisteredTableLocationReservationExpiresAtMs,
          ],
        );
        return rows[0]?.metadata_json;
      },
    );
    const source = this.crossNamespaceRegistration
      ? registrationRecoverySource(reclaimReservation, state, location)
      : undefined;
    const recoveringAcrossNamespaces = source !== undefined &&
      (reclaimReservation?.key[1] !== key[1] || !isLocationStrictlyWithinRoot(
        await this.resolveNamespaceLocation(id), state.location,
      ));
    if (recoveringAcrossNamespaces) {
      await options.authorizeRecovery?.(source);
    }
    try {
      await this.validateTablePathsAgainstCatalog(state, key, {
        metadataLocation: location,
        reclaimReservation,
        recoveringAcrossNamespaces,
      });
    } catch (error) {
      if (!(error instanceof UnverifiedTableLocationsError)) {
        throw error;
      }
      await this.assertTableLocationAvailable(id, state.location, {
        overlapCode: 'INVALID_ARGUMENT',
        checkEmpty: false,
        ignoreOwnReservation: true,
        reclaimReservation,
        recoveringAcrossNamespaces,
        ...(state['table-uuid'] !== undefined && {
          tableUuid: state['table-uuid'],
        }),
        ...(options.signal !== undefined && { signal: options.signal }),
      });
      await this.validateTablePathsAgainstCatalog(state, key, {
        metadataLocation: location,
        reclaimReservation,
        recoveringAcrossNamespaces,
      });
    }
    options.signal?.throwIfAborted();
    await options.validate?.(state, location);
    options.signal?.throwIfAborted();
    const approvedPlacement = recoveringAcrossNamespaces || (
      options.overwrite && await this.hasApprovedTableStorage(id, state)
    ) ? state : undefined;
    await this.insert(
      key, 'table', location, commitStatusPolicy(state), true, state,
      options.overwrite, options.signal, reclaimReservation,
      approvedPlacement,
    );
    const { openStoredLocalTable } =
      await import('../../../../table/local-table.js');
    return openStoredLocalTable(this.store(key), {
      location,
      state,
      version: metastoreMetadataVersion(location),
    });
  }

  private async resolveCreateTableLocation(
    id: TableIdentifier,
    custom?: string | URL,
    stageCreate = false,
  ): Promise<{ namespaceLocation: string; root: string }> {
    return createTableLocation({
      id,
      custom,
      stageCreate,
      warehouse: this.warehouse,
      customStorage: this.storage !== undefined,
      resolveNamespaceLocation: () => this.resolveNamespaceLocation(id),
    });
  }

  async unregisterTable(
    id: TableIdentifier,
    {
      signal,
      removeResourceGrants: removeGrants,
    }: CatalogOperationOptions = {},
  ): Promise<TableMetadataCommitResult> {
    const key = this.key(id);
    return unregisterTableAtHead(
      () => this.readMetadata(key, 'table', readTableMetadata),
      (result) => transaction(this.pool, async (client) => {
        await this.lockTableLocationPath(client, result.metadata.location);
        const reservation = await client.query(
          'SELECT 1 FROM iceberg_catalog_table_location_reservations WHERE ' +
            tableKey + ' AND expires_at_ms > $4 FOR UPDATE',
          [...key, Date.now()],
        );
        if (reservation.rows.length) {
          throw catalogCommitConflictError(
            'A staged table creation is already active',
            'CATALOG_ALREADY_EXISTS',
          );
        }
        const removed = await this.deleteTableLocation(client, key, {
          expectedMetadataLocation: result.metadataLocation,
        });
        if (!removed) {
          return false;
        }
        await removePostgreSQLTableResourceGrants(
          client, this.name, id, removeGrants,
        );
        await client.query(
          'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
            tableKey + ' AND expires_at_ms <= $4',
          [...key, Date.now()],
        );
        const inserted = await client.query(
          'INSERT INTO iceberg_catalog_table_location_reservations (' +
            'catalog_name, table_namespace, table_name, table_location, ' +
            'metadata_json, expires_at_ms) VALUES ($1, $2, $3, $4, $5, $6)',
          [
            ...key,
            result.metadata.location,
            stringifyIcebergJson(result.metadata),
            unregisteredTableLocationReservationExpiresAtMs,
          ],
        );
        if (!inserted.rowCount) {
          throw catalogCommitConflictError(
            'Could not reserve unregistered table storage',
          );
        }
        return true;
      }),
      signal,
    );
  }

  async renameTable(
    from: TableIdentifier,
    to: TableIdentifier,
    options: TableRenameOptions = {},
  ): Promise<void> {
    const { signal, expectedMetadataLocation, moveResourceGrants } = options;
    signal?.throwIfAborted();
    const crossNamespace = this.key(from)[1] !== this.key(to)[1];
    assertCrossNamespaceRenameAllowed(
      crossNamespace, this.crossNamespaceRegistration,
    );
    if (!crossNamespace) {
      await this.renameObject(
        from, to, 'table', signal, undefined, moveResourceGrants,
        expectedMetadataLocation,
      );
      return;
    }
    const head = await this.readMetadata(
      this.key(from), 'table', readTableMetadata,
    );
    if (expectedMetadataLocation !== undefined &&
        expectedMetadataLocation !== head.metadataLocation) {
      throw catalogCommitConflictError('Table metadata changed before rename');
    }
    assertLocationStrictlyWithinRoot(
      this.warehouse, head.metadata.location, 'INVALID_METADATA',
    );
    signal?.throwIfAborted();
    await this.renameObject(
      from, to, 'table', signal, head, moveResourceGrants,
    );
  }

  async dropTable(
    id: TableIdentifier,
    options: TableDropOptions = {},
  ): Promise<boolean> {
    options.signal?.throwIfAborted();
    if (!isTablePurge(options)) {
      return this.dropObject(
        id, 'table', options.signal, options.removeResourceGrants,
      );
    }
    const key = this.key(id);
    const location = options.expectedMetadataLocation ?? await awaitWithSignal(
      this.pointer(key, 'table'),
      options.signal,
    );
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
          throw catalogCommitConflictError(
            'Table metadata changed before purge',
          );
        }
        await removePostgreSQLTableResourceGrants(
          client, this.name, id, options.removeResourceGrants,
        );
        return references
          ? hasSharedPurgeMetadata(client, references())
          : false;
      }, undefined, options.signal),
      {
        warehouse: this.warehouse,
        finish: async (filesRemoved) => {
          if (filesRemoved) {
            await this.deleteTableLocation(this.pool, key);
          }
        },
        assertNoReservedLocationOverlap: (locations) =>
          this.assertNoOverlappingReservedLocations(
            key,
            undefined,
            locations,
          ),
      },
    );
  }
}
