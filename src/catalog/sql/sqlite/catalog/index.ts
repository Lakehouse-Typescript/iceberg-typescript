import { catalogCommitConflictError, catalogError } from '../../../errors.js';
import { metadataLocationString } from '../../../../metadata/location.js';

import {
  replaceFunctionDefinition,
  rollbackFunctionDefinition,
} from '../../../../function-metadata/index.js';
import type {
  CreateFunctionMetadataOptions,
  FunctionDataType,
  FunctionDefinitionInput,
  FunctionImplementationInput,
  FunctionMetadata,
} from '../../../../function-metadata/index.js';
import {
  updateMetastoreObject,
  readMetastoreFunctionMetadata,
  readMetastoreViewMetadata,
} from '../../catalog/metadata.js';
import type {
  LocalFunctionCommitOptions,
  LocalFunctionResponse,
} from '../../catalog/function.js';
import { createMetastoreFunctionMetadata } from '../../catalog/function.js';
import type {
  CatalogOperationOptions,
  TableIdentifier,
} from '../../../types.js';
import {
  createMetastoreViewMetadata,
  retainMetastoreViewVersions,
  replaceMetastoreViewMetadata,
  rollbackMetastoreViewMetadata,
} from '../../catalog/view.js';
import {
  metastoreDirectory,
  metastoreLocation,
} from '../../locations/location.js';
import { viewId } from '../../../view.js';
import type { ViewDefinition, ViewMetadata } from '../../../view.js';
import type { MetastoreViewMetadataChange } from '../../types.js';
import { sqliteBusy, storageTransactionKey } from '../database.js';
import { retrySQLiteBusy } from '../async-transaction.js';
import {
  defaultSQLiteBusyTimeoutMs,
  openSQLiteDatabase,
  validateSQLiteBusyTimeout,
} from '../open.js';
import type {
  CatalogObjectKey,
  SQLiteCatalogOptions,
  SQLiteViewResponse,
  SQLiteViewCommitOptions,
} from '../database.js';
import { SQLiteCatalogTaskQueue } from '../tasks/queue.js';
import {
  createSQLiteCatalogChangeEventAttributionTrigger,
  createSQLiteCatalogChangeEventTriggers,
} from '../events/schema.js';
import { currentCatalogChangeEventContext } from
  '../../events/context.js';
import { createCleanupTable } from '../../maintenance/retention.js';
import { awaitWithSignal } from '../../../../runtime/abort.js';
import type { CatalogMaintenanceWorkerCatalog } from
  '../../../../maintenance/catalog/worker.js';
import type {
  Catalog,
  SupportsNamespaces,
  ViewCatalog,
} from '../../../api.js';
import type { LocalTable } from '../../../../table/local-table.js';

export { SQLiteTransactionUnknownError } from '../database.js';
export type {
  SQLiteCatalogOptions,
  SQLiteCreateTableOptions,
  SQLiteViewResponse,
  SQLiteViewCommitOptions,
  SQLiteTransaction,
} from '../database.js';

const defaultSQLiteOpenTimeoutMs = 1000;

/** Iceberg catalog backed by SQLite. */
export class SQLiteCatalog extends SQLiteCatalogTaskQueue
  implements
    Catalog<LocalTable>,
    SupportsNamespaces,
    ViewCatalog,
    CatalogMaintenanceWorkerCatalog
{
  readonly supportsAtomicResourceGrantMutations = true;

  static async open(
    database: string | URL,
    options: SQLiteCatalogOptions,
  ): Promise<SQLiteCatalog> {
    const name = options.name ?? 'iceberg';
    if (typeof name !== 'string' || !name || name.includes('\0')) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Invalid SQLite catalog name',
      );
    }
    const warehouse = metastoreDirectory(
      options.warehouse,
      options.fileIO !== undefined,
    );
    const timeout = validateSQLiteBusyTimeout(
      options.busyTimeoutMs ?? defaultSQLiteBusyTimeoutMs,
      'catalog',
    );
    const { db, filename } = await openSQLiteDatabase(database);
    try {
      const openTimeout = options.busyTimeoutMs ?? defaultSQLiteOpenTimeoutMs;
      const openDeadline = Date.now() + openTimeout;
      db.function('iceberg_catalog_change_principal_id', () =>
        currentCatalogChangeEventContext()?.principal.id ?? null);
      db.function('iceberg_catalog_change_request_id', () =>
        currentCatalogChangeEventContext()?.request.id ?? null);
      db.function('iceberg_catalog_change_request_method', () =>
        currentCatalogChangeEventContext()?.request.method ?? null);
      db.function('iceberg_catalog_change_request_path', () =>
        currentCatalogChangeEventContext()?.request.path ?? null);
      db.exec('PRAGMA busy_timeout = 0');
      if (filename !== ':memory:') {
        const result = await retrySQLiteBusy(
          () => db.prepare('PRAGMA journal_mode = WAL').get(), openTimeout,
        );
        if (result?.journal_mode !== 'wal') {
          throw catalogError(
            'SERVICE_UNAVAILABLE',
            'SQLite could not enable WAL journal mode',
          );
        }
      }
      const catalog = new SQLiteCatalog(
        db,
        storageTransactionKey(db, filename),
        name,
        warehouse,
        options.strictNamespaces ?? false,
        timeout,
        options.fileIO,
      );
      catalog.crossNamespaceRegistration =
        options.allowCrossNamespaceRegistration === true;
      if (catalog.storageTransaction) {
        await catalog.storageTransaction.catch(() => {});
      }
      const { initializeSQLiteCatalogSchema } =
        await import('./schema.js');
      await catalog.withTransactionAsync(() => {
        initializeSQLiteCatalogSchema(
          db,
          name,
          () => catalog.hasRecordType(),
        );
        if (options.remoteMetadataCleanup === 'managed') {
          db.exec(createCleanupTable);
        }
      }, Math.max(0, openDeadline - Date.now()));
      db.exec('PRAGMA busy_timeout = ' + timeout);
      createSQLiteCatalogChangeEventAttributionTrigger(db);
      return catalog;
    } catch (error) {
      db.close();
      if (sqliteBusy(error)) {
        throw catalogCommitConflictError(
          'SQLite catalog was busy while opening',
        );
      }
      throw error;
    }
  }

  upgradeSchema(): boolean {
    return this.withTransaction(() => {
      if (this.hasRecordType()) {
        return false;
      }
      this.db.exec(
        'ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5)',
      );
      createSQLiteCatalogChangeEventTriggers(this.db, true);
      return true;
    });
  }

  async renameView(
    from: TableIdentifier,
    to: TableIdentifier,
    { signal, moveResourceGrants }: CatalogOperationOptions = {},
  ): Promise<void> {
    signal?.throwIfAborted();
    this.renameObject(from, to, 'view', undefined, moveResourceGrants);
  }

  async dropView(
    id: TableIdentifier,
    { signal, removeResourceGrants }: CatalogOperationOptions = {},
  ): Promise<boolean> {
    signal?.throwIfAborted();
    return this.dropObject(id, 'view', removeResourceGrants);
  }

  async loadView(
    id: TableIdentifier,
    { expectedUuid, signal }: { expectedUuid?: string } &
      CatalogOperationOptions = {},
  ): Promise<SQLiteViewResponse> {
    signal?.throwIfAborted();
    const view = await awaitWithSignal(this.readMetadata(
      this.objectKey(id),
      'view',
      (io, location) =>
        readMetastoreViewMetadata(io, location, this.warehouse),
    ), signal);
    signal?.throwIfAborted();
    if (
      expectedUuid !== undefined &&
      expectedUuid.toLowerCase() !== view.metadata['view-uuid'].toLowerCase()
    ) {
      throw catalogError(
        'COMMIT_BASE_REPLACED',
        'View UUID changed while refreshing metadata',
      );
    }
    return view;
  }

  async createView(
    id: TableIdentifier,
    definition: ViewDefinition,
    { signal }: CatalogOperationOptions = {},
  ): Promise<SQLiteViewResponse> {
    signal?.throwIfAborted();
    this.objectFilter('view');
    const key = this.objectKey(id);
    const dir = metastoreLocation(this.warehouse, ...id.namespace, id.name);
    const metadata = createMetastoreViewMetadata(id.namespace, definition, dir);
    const metadataLocation = await this.writeObjectMetadata(
      0,
      metadata,
      (location) => {
        signal?.throwIfAborted();
        return this.insertObject(key, 'view', location);
      },
    );
    return { metadata, metadataLocation };
  }

  async registerView(
    id: TableIdentifier,
    metadataLocation: string | URL,
    { signal }: CatalogOperationOptions = {},
  ): Promise<SQLiteViewResponse> {
    signal?.throwIfAborted();
    this.objectFilter('view');
    const key = this.objectKey(id);
    const location = metadataLocationString(metadataLocation);
    const metadata = await awaitWithSignal(readMetastoreViewMetadata(
      this.io, location, this.warehouse,
    ), signal);
    signal?.throwIfAborted();
    metastoreDirectory(metadata.location, this.storage !== undefined);
    this.insertObject(key, 'view', location, true);
    return { metadata, metadataLocation: location };
  }

  async replaceView(
    id: TableIdentifier,
    options: ViewDefinition,
    commit: SQLiteViewCommitOptions = {},
  ): Promise<SQLiteViewResponse> {
    const namespace = [...id.namespace];
    const definition = structuredClone(options);
    return this.updateView(this.objectKey(id), commit, (metadata) =>
      replaceMetastoreViewMetadata(namespace, metadata, definition),
    );
  }

  async commitViewMetadata(
    change: MetastoreViewMetadataChange,
  ): Promise<SQLiteViewResponse> {
    const metadata = retainMetastoreViewVersions(
      structuredClone(change.metadata),
    );
    return this.updateView(
      this.objectKey(change.identifier),
      { expectedMetadataLocation: change.expectedMetadataLocation },
      () => metadata,
    );
  }

  async rollbackView(
    id: TableIdentifier,
    versionId: number,
    commit: SQLiteViewCommitOptions = {},
  ): Promise<SQLiteViewResponse> {
    viewId(versionId, 'view version ID');
    return this.updateView(this.objectKey(id), commit, (metadata) =>
      rollbackMetastoreViewMetadata(metadata, versionId),
    );
  }

  private async updateView(
    key: CatalogObjectKey,
    { expectedMetadataLocation }: SQLiteViewCommitOptions,
    update: (metadata: ViewMetadata) => ViewMetadata,
  ): Promise<SQLiteViewResponse> {
    const base = await this.readMetadata(
      key,
      'view',
      (io, location) =>
        readMetastoreViewMetadata(io, location, this.warehouse),
    );
    return updateMetastoreObject(
      base, expectedMetadataLocation, 'View', update,
      (version, metadata) =>
        this.writeObjectMetadata(version, metadata, (location) =>
          this.swapPointer(key, 'view', base.metadataLocation, location),
        ),
    );
  }

  loadFunction(id: TableIdentifier): Promise<LocalFunctionResponse> {
    return this.readMetadata(
      this.objectKey(id),
      'function',
      readMetastoreFunctionMetadata,
    );
  }

  async createFunction(
    id: TableIdentifier,
    definitions: readonly FunctionDefinitionInput[],
    options: CreateFunctionMetadataOptions = {},
  ): Promise<LocalFunctionResponse> {
    const key = this.objectKey(id);
    const metadata = createMetastoreFunctionMetadata(
      this.warehouse, id, this.storage !== undefined, definitions, options,
    );
    const metadataLocation = await this.writeObjectMetadata(
      0,
      metadata,
      (path) => this.insertObject(key, 'function', path),
    );
    return { metadata, metadataLocation };
  }

  replaceFunction(
    id: TableIdentifier,
    signature: string | readonly FunctionDataType[],
    input: FunctionImplementationInput,
    options: LocalFunctionCommitOptions = {},
  ): Promise<LocalFunctionResponse> {
    const key = structuredClone(signature);
    const implementation = structuredClone(input);
    const { now } = options;
    return this.updateFunction(this.objectKey(id), options, (metadata) =>
      replaceFunctionDefinition(metadata, key, implementation, now),
    );
  }

  rollbackFunction(
    id: TableIdentifier,
    signature: string | readonly FunctionDataType[],
    versionId: number,
    options: LocalFunctionCommitOptions = {},
  ): Promise<LocalFunctionResponse> {
    const key = structuredClone(signature);
    const { now } = options;
    return this.updateFunction(this.objectKey(id), options, (metadata) =>
      rollbackFunctionDefinition(metadata, key, versionId, now),
    );
  }

  private async updateFunction(
    key: CatalogObjectKey,
    { expectedMetadataLocation }: LocalFunctionCommitOptions,
    update: (metadata: FunctionMetadata) => FunctionMetadata,
  ): Promise<LocalFunctionResponse> {
    const base = await this.readMetadata(
      key,
      'function',
      readMetastoreFunctionMetadata,
    );
    return updateMetastoreObject(
      base, expectedMetadataLocation, 'Function', update,
      (version, metadata) =>
        this.writeObjectMetadata(version, metadata, (location) =>
          this.swapPointer(key, 'function', base.metadataLocation, location),
        ),
    );
  }
}
