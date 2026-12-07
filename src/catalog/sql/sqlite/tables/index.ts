import { catalogCommitConflictError, catalogError } from '../../../errors.js';
import {
  metadataCodec,
} from '../../../../table/local/metadata.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import type { LocalTransaction } from '../../../../table/local/transaction.js';
import type { Schema, TableMetadata } from '../../../../metadata/index.js';
import { stringifyIcebergJson } from '../../../../metadata/index.js';
import {
  loadMetastoreTable,
  metastoreMetadataVersion as metadataVersion,
} from '../../catalog/metadata.js';
import { unregisterTableAtHead } from '../../catalog/unregister.js';
import { canCleanRemoteMetadata } from '../../maintenance/retention.js';
import type {
  CatalogOperationOptions,
  TableIdentifier,
  TableMetadataCommitResult,
  TableRegistrationOptions,
  TableRenameOptions,
} from '../../../types.js';
import type {
  MetastoreTableTransactionMode,
} from '../../transactions/transaction.js';
import {
  isRemoteMetastorePath,
  assertLocationStrictlyWithinRoot,
  assertLocationWithinRoot,
  isLocationStrictlyWithinRoot,
  isSameLocation,
  metastoreLocation,
  metastoreObjectLocation,
} from '../../locations/location.js';
import {
  unregisteredTableLocationReservationExpiresAtMs,
} from '../../locations/base.js';
import { isTablePurge, purgeMetastoreTable } from '../../maintenance/purge.js';
import { validateTablePaths } from '../../locations/table-paths.js';
import type {
  TableDropOptions,
  TablePurgeOptions,
} from '../../maintenance/purge.js';
import type { LocalTable } from '../../../../table/local-table.js';
import type { WriteOptions } from '../../../../write/control.js';
import type { SQLiteCreateTableOptions } from '../database.js';
import { SQLiteCatalogTransactions } from './transactions.js';

export class SQLiteCatalogTables extends SQLiteCatalogTransactions {
  loadTable(
    id: TableIdentifier,
    options: Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    const store = this.store(this.objectKey(id));
    return loadMetastoreTable(store, options.signal);
  }

  async createTable(
    id: TableIdentifier,
    schema: Schema,
    options: SQLiteCreateTableOptions & Pick<WriteOptions, 'signal'> = {},
  ): Promise<LocalTable> {
    options.signal?.throwIfAborted();
    if (this.tableOrViewExists(id)) {
      throw catalogError('CATALOG_ALREADY_EXISTS', 'Table already exists');
    }
    const key = this.objectKey(id);
    const store = this.store(key);
    const { location: custom, signal, ...metadataOptions } = options;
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
      root,
      schema,
      metadataOptions,
    );
    const location = await this.publishMetadata(
      0,
      contents,
      metadataCodec(state.properties),
      state,
      (path) =>
        this.insertObject(key, 'table', path, false, true, state.location),
      signal && (async () => signal.throwIfAborted()),
      key,
    );
    return openStoredLocalTable(store, { location, state, version: 0 });
  }

  async prepareTableMetadata(
    id: TableIdentifier,
    schema: Schema,
    options: SQLiteCreateTableOptions & { stageCreate?: boolean } = {},
  ): Promise<TableMetadata> {
    const { stageCreate, location, ...metadataOptions } = options;
    const { namespaceLocation, root } = await this.resolveCreateTableLocation(
      id, location, stageCreate,
    );
    await this.assertTableLocationAvailable(id, root, {
      ...(location === undefined && { namespaceLocation }),
      checkEmpty: location !== undefined && !this.tableOrViewExists(id),
      ...(location !== undefined && { overlapCode: 'INVALID_ARGUMENT' }),
    });
    const { prepareLocalTableMetadata } =
      await import('../../../../table/local-table.js');
    const state = prepareLocalTableMetadata(root, schema, metadataOptions)
      .state;
    await this.validateTablePathsAgainstCatalog(state, this.objectKey(id));
    return state;
  }

  tableOrViewExists(id: TableIdentifier): boolean {
    const key = this.objectKey(id);
    return this.db.prepare(
      'SELECT 1 FROM iceberg_tables WHERE catalog_name = ? AND ' +
        'table_namespace = ? AND table_name = ? LIMIT 1',
    ).get(...key) !== undefined;
  }

  createTransaction(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: SQLiteCreateTableOptions = {},
    writeOptions: WriteOptions = {},
  ): Promise<LocalTable> {
    return this.replacement(id, schema, work, options, writeOptions, 'create');
  }

  replaceTransaction(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: SQLiteCreateTableOptions = {},
    writeOptions: WriteOptions = {},
  ): Promise<LocalTable> {
    return this.replacement(id, schema, work, options, writeOptions, 'replace');
  }

  createOrReplaceTransaction(
    id: TableIdentifier,
    schema: Schema,
    work: (tx: LocalTransaction) => void | Promise<void>,
    options: SQLiteCreateTableOptions = {},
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
    options: SQLiteCreateTableOptions,
    writeOptions: WriteOptions,
    mode: MetastoreTableTransactionMode,
  ): Promise<LocalTable> {
    const key = this.objectKey(id);
    const namespaceLocation = await this.resolveNamespaceLocation(id);
    const currentMetadataLocation = this.readPointer(key, 'table');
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
        name: 'SQLite',
        customStorage: this.storage !== undefined,
        mode,
        tableExists: () => this.readPointer(key, 'table'),
        viewExists: () => this.hasRecordType()
          ? this.readPointer(key, 'view')
          : undefined,
        publishCreate: (commit, beforeCommit) =>
          this.publishMetadata(
            commit.version,
            commit.contents,
            commit.codec,
            commit.state,
            (path) =>
              this.insertObject(
                key,
                'table',
                path,
                false,
                true,
                commit.state.location,
              ),
            beforeCommit,
            key,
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
    options: TableRegistrationOptions = {},
  ): Promise<LocalTable> {
    options.signal?.throwIfAborted();
    const key = this.objectKey(id);
    const store = this.store(key);
    const location = metadataLocation instanceof URL
      ? metadataLocation.href : metadataLocation;
    assertLocationWithinRoot(
      this.warehouse, location, 'INVALID_METADATA',
    );
    const read = async () => {
      const state = await readTableMetadata(this.io, location);
      const { reclaimableTableReservation, registrationRecoverySource } =
        await import('../../locations/unregistered-reservation.js');
      const reclaimReservation = await reclaimableTableReservation(
        this.db.prepare(
          'SELECT catalog_name, table_namespace, table_name, table_location ' +
            'FROM iceberg_catalog_table_location_reservations ' +
            'WHERE catalog_name = ? AND expires_at_ms = ?',
        ).all(key[0], unregisteredTableLocationReservationExpiresAtMs),
        state,
        location,
        (key, tableLocation) => this.db.prepare(
          'SELECT metadata_json FROM ' +
            'iceberg_catalog_table_location_reservations WHERE ' +
            'catalog_name = ? AND table_namespace = ? AND table_name = ? AND ' +
            'table_location = ? AND expires_at_ms = ?',
        ).get(
          ...key,
          tableLocation,
          unregisteredTableLocationReservationExpiresAtMs,
        )?.metadata_json,
      );
      const source = this.crossNamespaceRegistration
        ? registrationRecoverySource(reclaimReservation, state, location)
        : undefined;
      const recoveringAcrossNamespaces = source !== undefined &&
        (reclaimReservation?.key[1] !== key[1] ||
          !isLocationStrictlyWithinRoot(
            await this.resolveNamespaceLocation(id), state.location,
          ));
      if (recoveringAcrossNamespaces) {
        await options.authorizeRecovery?.(source);
      }
      assertLocationWithinRoot(
        this.warehouse, state.location, 'INVALID_METADATA',
      );
      await validateTablePaths(this.io, state, {
        warehouse: this.warehouse,
        metadataLocation: location,
        includeSnapshotFiles: false,
      });
      await this.assertTableLocationAvailable(id, state.location, {
        overlapCode: 'INVALID_ARGUMENT',
        checkEmpty: false,
        reclaimReservation,
        recoveringAcrossNamespaces,
      });
      await this.validateTablePathsAgainstCatalog(state, key, {
        metadataLocation: location,
        reclaimReservation,
        recoveringAcrossNamespaces,
      });
      options.signal?.throwIfAborted();
      await options.validate?.(state, location);
      options.signal?.throwIfAborted();
      const approvedPlacement = recoveringAcrossNamespaces || (
        options.overwrite && this.hasApprovedTableStorage(id, state)
      ) ? state : undefined;
      return {
        state,
        reclaimReservation,
        recoveringAcrossNamespaces,
        approvedPlacement,
      };
    };
    const publish = (
      registration: Awaited<ReturnType<typeof read>>,
      transaction: boolean,
    ) => this.insertObject(
      key, 'table', location, true, transaction, registration.state.location,
      undefined, false, options.overwrite, registration.reclaimReservation,
      registration.approvedPlacement,
    );
    let state: Awaited<ReturnType<typeof read>>;
    if (this.managesMetadataCleanup) {
      state = await read();
      this.withTransaction(() => {
        this.assertCleanupReferences([location], state.state);
        publish(state, false);
      });
    } else if (
      isRemoteMetastorePath(location) && canCleanRemoteMetadata(this.io)
    ) {
      state = await this.withStorageTransaction(
        read,
        (registration) => {
          this.assertCleanupReferences([location], registration.state);
          publish(registration, false);
          return registration;
        },
      );
    } else {
      state = await read();
      if (this.storageTransaction) {
        await this.storageTransaction.catch(() => {});
      }
      publish(state, true);
    }
    const { openStoredLocalTable } =
      await import('../../../../table/local-table.js');
    return openStoredLocalTable(store, {
      location,
      state: state.state,
      version: metadataVersion(location),
    });
  }

  async unregisterTable(
    id: TableIdentifier,
    { signal }: CatalogOperationOptions = {},
  ): Promise<TableMetadataCommitResult> {
    const key = this.objectKey(id);
    return unregisterTableAtHead(
      () => this.readMetadata(key, 'table', readTableMetadata),
      (result) => this.withTransaction(() => {
        const now = Date.now();
        const reservation = this.db.prepare(
          'SELECT 1 FROM iceberg_catalog_table_location_reservations WHERE ' +
            'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
            'AND expires_at_ms > ?',
        ).get(...key, now);
        if (reservation) {
          throw catalogCommitConflictError(
            'A staged table creation is already active',
            'CATALOG_ALREADY_EXISTS',
          );
        }
        const changed = this.db
          .prepare(
            'DELETE FROM iceberg_tables WHERE catalog_name = ? AND ' +
              'table_namespace = ? AND table_name = ?' +
              ' AND metadata_location = ?' +
              this.objectFilter('table'),
          )
          .run(...key, result.metadataLocation).changes;
        if (changed !== 1) {
          return false;
        }
        this.deleteTableLocation(key);
        this.db.prepare(
          'DELETE FROM iceberg_catalog_table_location_reservations WHERE ' +
            'catalog_name = ? AND table_namespace = ? AND table_name = ? ' +
            'AND expires_at_ms <= ?',
        ).run(...key, now);
        const inserted = this.db.prepare(
          'INSERT INTO iceberg_catalog_table_location_reservations (' +
            'catalog_name, table_namespace, table_name, table_location, ' +
            'metadata_json, expires_at_ms) VALUES (?, ?, ?, ?, ?, ?)',
        ).run(
          ...key,
          result.metadata.location,
          stringifyIcebergJson(result.metadata),
          unregisteredTableLocationReservationExpiresAtMs,
        ).changes;
        if (inserted !== 1) {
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
    const { signal, expectedMetadataLocation, moveTableGrants } = options;
    signal?.throwIfAborted();
    const crossNamespace = this.objectKey(from)[1] !== this.objectKey(to)[1];
    if (!crossNamespace || !this.crossNamespaceRegistration) {
      this.renameObject(from, to, 'table');
      return;
    }
    const head = await this.readMetadata(
      this.objectKey(from), 'table', readTableMetadata,
    );
    if (expectedMetadataLocation !== undefined &&
        expectedMetadataLocation !== head.metadataLocation) {
      throw catalogCommitConflictError('Table metadata changed before rename');
    }
    assertLocationStrictlyWithinRoot(
      this.warehouse, head.metadata.location, 'INVALID_METADATA',
    );
    signal?.throwIfAborted();
    this.renameObject(from, to, 'table', head, moveTableGrants);
  }

  async dropTable(
    id: TableIdentifier,
    options: TableDropOptions = {},
  ): Promise<boolean> {
    options.signal?.throwIfAborted();
    return isTablePurge(options)
      ? this.purgeTable(id, options)
      : this.dropObject(id, 'table');
  }

  private async purgeTable(
    id: TableIdentifier,
    options: true | TablePurgeOptions,
  ): Promise<boolean> {
    const key = this.objectKey(id);
    const location = this.readPointer(key, 'table');
    if (!location) {
      return false;
    }
    if (
      typeof options === 'object' &&
      options.expectedMetadataLocation !== undefined &&
      options.expectedMetadataLocation !== location
    ) {
      throw catalogCommitConflictError(
        'Table metadata changed before purge',
      );
    }
    return purgeMetastoreTable(this.io, location, options, (references) =>
      this.withTransaction(() => {
        const changed = this.db
          .prepare(
            'DELETE FROM iceberg_tables WHERE catalog_name = ? AND ' +
              'table_namespace = ? AND table_name = ?' +
              ' AND metadata_location = ?' +
              this.objectFilter('table'),
          )
          .run(...key, location).changes;
        if (!changed) {
          throw catalogCommitConflictError(
            'Table metadata changed before purge',
          );
        }
        if (!references) {
          return false;
        }
        const metadata = references();
        const pointers = this.db
          .prepare(
            'SELECT metadata_location, previous_metadata_location FROM ' +
              'iceberg_tables',
          )
          .all();
        return metadata.shares(pointers);
      }),
      {
        warehouse: this.warehouse,
        finish: (filesRemoved) => {
          if (filesRemoved) {
            this.withTransaction(() => this.deleteTableLocation(key));
          }
        },
        assertNoReservedLocationOverlap: (locations) =>
          this.assertNoOverlappingReservedLocations(key, locations),
      },
    );
  }
}
