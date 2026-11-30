import { IcebergError } from '../../../errors.js';
import {
  catalogIcebergTypeVarcharLength,
  catalogIdentifierVarcharLength,
  catalogMetadataLocationVarcharLength,
  catalogPropertyKeyVarcharLength,
  catalogPropertyValueVarcharLength,
} from '../constants.js';
import {
  replaceFunctionDefinition,
  rollbackFunctionDefinition,
} from '../../../function-metadata/index.js';
import type {
  CreateFunctionMetadataOptions,
  FunctionDataType,
  FunctionDefinitionInput,
  FunctionImplementationInput,
  FunctionMetadata,
} from '../../../function-metadata/index.js';
import { commitStatusPolicy } from '../../../commit/status.js';
import {
  updateMetastoreObject,
  readMetastoreFunctionMetadata,
  readMetastoreViewMetadata,
} from '../metadata.js';
import type {
  LocalFunctionCommitOptions,
  LocalFunctionResponse,
} from '../function.js';
import { createMetastoreFunctionMetadata } from '../function.js';
import {
  createMetastoreViewMetadata,
  replaceMetastoreViewMetadata,
  rollbackMetastoreViewMetadata,
} from '../view.js';
import type { TableIdentifier } from '../../types.js';
import { metastoreDirectory, metastoreLocation } from '../location.js';
import { viewId } from '../../view.js';
import type { ViewDefinition, ViewMetadata } from '../../view.js';
import {
  catalogsPresent,
  hasRecordType,
  registeredLocation,
  initializePostgresCleanup,
  postgresCleanupExists,
  transaction,
} from './common.js';
import type {
  PostgreSQLPool,
  PostgreSQLCatalogOptions,
  PostgreSQLViewResponse,
  PostgreSQLViewCommitOptions,
  TableKey,
} from './common.js';
import { PostgreSQLCatalogTables } from './tables.js';

export {
  PostgreSQLTransactionUnknownError,
} from './common.js';
export type {
  PostgreSQLClient,
  PostgreSQLPool,
  PostgreSQLCatalogOptions,
  PostgreSQLCreateTableOptions,
  PostgreSQLViewResponse,
  PostgreSQLViewCommitOptions,
  PostgreSQLTransaction,
} from './common.js';

export class PostgreSQLCatalog extends PostgreSQLCatalogTables {
  static async open(
    pool: PostgreSQLPool,
    options: PostgreSQLCatalogOptions,
  ): Promise<PostgreSQLCatalog> {
    const name = options.name ?? 'iceberg';
    if (typeof name !== 'string' || !name.trim() || name.includes('\0')) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid PostgreSQL catalog name',
      );
    }
    const warehouse = metastoreDirectory(
      options.warehouse,
      options.fileIO !== undefined,
    );
    if (!(await pool.query(catalogsPresent)).rows[0]?.ready) {
      if (options.initialize === false) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'PostgreSQL JDBC catalog tables are missing',
        );
      }
      await transaction(pool, async (client) => {
        await client.query(
          "SELECT pg_advisory_xact_lock(hashtext('Iceberg JDBC catalog " +
            "setup'), hashtext(current_schema()))",
        );
        await client.query(
          'CREATE TABLE IF NOT EXISTS iceberg_tables (' +
            (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
              'NOT NULL, table_namespace ' +
              `VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
              `table_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
              'NOT NULL, ') +
            (`metadata_location ` +
              `VARCHAR(${catalogMetadataLocationVarcharLength}), ` +
              'previous_metadata_location ' +
              `VARCHAR(${catalogMetadataLocationVarcharLength}), ` +
              `iceberg_type VARCHAR(${catalogIcebergTypeVarcharLength}), `) +
            'PRIMARY KEY (catalog_name, table_namespace, table_name))',
        );
        await client.query(
          'CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (' +
            (`catalog_name VARCHAR(${catalogIdentifierVarcharLength}) ` +
              `NOT NULL, namespace ` +
              `VARCHAR(${catalogIdentifierVarcharLength}) ` +
              'NOT NULL, ') +
            (`property_key VARCHAR(${catalogPropertyKeyVarcharLength}), ` +
              `property_value VARCHAR(${catalogPropertyValueVarcharLength}), ` +
              'PRIMARY KEY (catalog_name, namespace, property_key))'),
        );
      });
    }
    const typedRecords = (await pool.query(hasRecordType)).rows.length !== 0;
    const catalog = new PostgreSQLCatalog(
      pool,
      name,
      warehouse,
      options.strictNamespaces ?? false,
      typedRecords,
      options.fileIO,
    );
    if (
      options.remoteMetadataCleanup === 'managed' &&
      !(await postgresCleanupExists(pool))
    ) {
      if (options.initialize === false) {
        throw new IcebergError(
          'INVALID_OPERATION', 'PostgreSQL metadata cleanup table is missing',
        );
      }
      await transaction(pool, initializePostgresCleanup);
    }
    catalog.managesMetadataCleanup = await postgresCleanupExists(pool);
    return catalog;
  }

  async renameView(from: TableIdentifier, to: TableIdentifier): Promise<void> {
    await this.requireViewSupport();
    return this.renameObject(from, to, 'view');
  }

  async dropView(id: TableIdentifier): Promise<boolean> {
    await this.requireViewSupport();
    return this.dropObject(id, 'view');
  }

  async loadView(
    id: TableIdentifier,
    { expectedUuid }: { expectedUuid?: string } = {},
  ): Promise<PostgreSQLViewResponse> {
    const key = this.key(id);
    await this.requireViewSupport();
    const view = await this.readMetadata(
      key,
      'view',
      readMetastoreViewMetadata,
    );
    if (
      expectedUuid !== undefined &&
      expectedUuid.toLowerCase() !== view.metadata['view-uuid'].toLowerCase()
    ) {
      throw new IcebergError(
        'COMMIT_BASE_REPLACED',
        'View UUID changed while refreshing metadata',
      );
    }
    return view;
  }

  async createView(
    id: TableIdentifier,
    options: ViewDefinition,
  ): Promise<PostgreSQLViewResponse> {
    const key = this.key(id);
    const location = metastoreLocation(
      this.warehouse,
      ...id.namespace,
      id.name,
    );
    const metadata = createMetastoreViewMetadata(
      id.namespace,
      options,
      location,
    );
    await this.requireViewSupport();
    const policy = commitStatusPolicy(metadata);
    const metadataLocation = await this.writeObjectMetadata(
      0,
      metadata,
      (path) => this.insert(key, 'view', path, policy),
    );
    return { metadata, metadataLocation };
  }

  async registerView(
    id: TableIdentifier,
    location: string | URL,
  ): Promise<PostgreSQLViewResponse> {
    const key = this.key(id);
    const metadataLocation = registeredLocation(
      location,
      this.storage !== undefined,
    );
    await this.requireViewSupport();
    const metadata = await readMetastoreViewMetadata(this.io, metadataLocation);
    metastoreDirectory(metadata.location, this.storage !== undefined);
    await this.insert(
      key,
      'view',
      metadataLocation,
      commitStatusPolicy(metadata),
      true,
    );
    return { metadata, metadataLocation };
  }

  async replaceView(
    id: TableIdentifier,
    options: ViewDefinition,
    commit: PostgreSQLViewCommitOptions = {},
  ): Promise<PostgreSQLViewResponse> {
    const namespace = [...id.namespace];
    const definition = structuredClone(options);
    return this.updateView(this.key(id), commit, (metadata) =>
      replaceMetastoreViewMetadata(namespace, metadata, definition),
    );
  }

  async rollbackView(
    id: TableIdentifier,
    versionId: number,
    commit: PostgreSQLViewCommitOptions = {},
  ): Promise<PostgreSQLViewResponse> {
    viewId(versionId, 'view version ID');
    return this.updateView(this.key(id), commit, (metadata) =>
      rollbackMetastoreViewMetadata(metadata, versionId),
    );
  }

  private async updateView(
    key: TableKey,
    { expectedMetadataLocation }: PostgreSQLViewCommitOptions,
    update: (metadata: ViewMetadata) => ViewMetadata,
  ): Promise<PostgreSQLViewResponse> {
    await this.requireViewSupport();
    const base = await this.readMetadata(
      key,
      'view',
      readMetastoreViewMetadata,
    );
    return updateMetastoreObject(
      base, expectedMetadataLocation, 'View', update,
      (version, metadata) => {
        const policy = commitStatusPolicy(base.metadata);
        return this.writeObjectMetadata(version, metadata, (location) =>
          this.confirmPublication(key, 'view', location, policy, () =>
            this.swapPointer(key, 'view', base.metadataLocation, location),
          ),
        );
      },
    );
  }

  loadFunction(id: TableIdentifier): Promise<LocalFunctionResponse> {
    return this.readMetadata(
      this.key(id),
      'function',
      readMetastoreFunctionMetadata,
    );
  }

  async createFunction(
    id: TableIdentifier,
    definitions: readonly FunctionDefinitionInput[],
    options: CreateFunctionMetadataOptions = {},
  ): Promise<LocalFunctionResponse> {
    const key = this.key(id);
    const metadata = createMetastoreFunctionMetadata(
      this.warehouse, id, this.storage !== undefined, definitions, options,
    );
    const policy = commitStatusPolicy(metadata);
    const metadataLocation = await this.writeObjectMetadata(
      0,
      metadata,
      (path) => this.insert(key, 'function', path, policy),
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
    return this.updateFunction(this.key(id), options, (metadata) =>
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
    return this.updateFunction(this.key(id), options, (metadata) =>
      rollbackFunctionDefinition(metadata, key, versionId, now),
    );
  }

  private async updateFunction(
    key: TableKey,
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
      (version, metadata) => {
        const policy = commitStatusPolicy(base.metadata);
        return this.writeObjectMetadata(version, metadata, (location) =>
          this.confirmPublication(key, 'function', location, policy, () =>
            this.swapPointer(key, 'function', base.metadataLocation, location),
          ),
        );
      },
    );
  }
}
