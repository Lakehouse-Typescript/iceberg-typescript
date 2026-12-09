import { catalogError } from '../../../errors.js';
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
import { commitStatusPolicy } from '../../../../commit/status.js';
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
import {
  createMetastoreViewMetadata,
  retainMetastoreViewVersions,
  replaceMetastoreViewMetadata,
  rollbackMetastoreViewMetadata,
} from '../../catalog/view.js';
import type {
  CatalogOperationOptions,
  TableIdentifier,
} from '../../../types.js';
import {
  metastoreDirectory,
  metastoreLocation,
} from '../../locations/location.js';
import { viewId } from '../../../view.js';
import type { ViewDefinition, ViewMetadata } from '../../../view.js';
import type { MetastoreViewMetadataChange } from '../../types.js';
import { registeredLocation } from '../database.js';
import type {
  PostgreSQLViewResponse,
  PostgreSQLViewCommitOptions,
  TableKey,
} from '../database.js';
import { PostgreSQLCatalogTables } from '../tables/index.js';
import { awaitWithSignal } from '../../../../runtime/abort.js';

export class PostgreSQLCatalogObjects extends PostgreSQLCatalogTables {
  async renameView(
    from: TableIdentifier,
    to: TableIdentifier,
    { signal, moveResourceGrants }: CatalogOperationOptions = {},
  ): Promise<void> {
    signal?.throwIfAborted();
    await this.requireViewSupport();
    return this.renameObject(
      from, to, 'view', signal, undefined, moveResourceGrants,
    );
  }
  async dropView(
    id: TableIdentifier,
    { signal, removeResourceGrants }: CatalogOperationOptions = {},
  ): Promise<boolean> {
    signal?.throwIfAborted();
    await this.requireViewSupport();
    return this.dropObject(id, 'view', signal, removeResourceGrants);
  }
  async loadView(
    id: TableIdentifier,
    { expectedUuid, signal }: { expectedUuid?: string } &
      CatalogOperationOptions = {},
  ): Promise<PostgreSQLViewResponse> {
    signal?.throwIfAborted();
    const key = this.key(id);
    await this.requireViewSupport();
    const view = await awaitWithSignal(this.readMetadata(
      key,
      'view',
      (io, location) =>
        readMetastoreViewMetadata(io, location, this.warehouse),
    ), signal);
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
  ): Promise<PostgreSQLViewResponse> {
    signal?.throwIfAborted();
    const key = this.key(id);
    const location = metastoreLocation(
      this.warehouse,
      ...id.namespace,
      id.name,
    );
    const metadata = createMetastoreViewMetadata(
      id.namespace,
      definition,
      location,
    );
    await this.requireViewSupport();
    const policy = commitStatusPolicy(metadata);
    const metadataLocation = await this.writeObjectMetadata(
      0,
      metadata,
      (path) =>
        this.insert(key, 'view', path, policy, false, undefined, false, signal),
    );
    return { metadata, metadataLocation };
  }
  async registerView(
    id: TableIdentifier,
    location: string | URL,
    { signal }: CatalogOperationOptions = {},
  ): Promise<PostgreSQLViewResponse> {
    signal?.throwIfAborted();
    const key = this.key(id);
    const metadataLocation = registeredLocation(
      location,
      this.storage !== undefined,
    );
    await this.requireViewSupport();
    const metadata = await awaitWithSignal(readMetastoreViewMetadata(
      this.io, metadataLocation, this.warehouse,
    ), signal);
    signal?.throwIfAborted();
    metastoreDirectory(metadata.location, this.storage !== undefined);
    await this.insert(
      key,
      'view',
      metadataLocation,
      commitStatusPolicy(metadata),
      true,
      undefined,
      false,
      signal,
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
  async commitViewMetadata(
    change: MetastoreViewMetadataChange,
  ): Promise<PostgreSQLViewResponse> {
    const metadata = retainMetastoreViewVersions(
      structuredClone(change.metadata),
    );
    return this.updateView(
      this.key(change.identifier),
      { expectedMetadataLocation: change.expectedMetadataLocation },
      () => metadata,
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
      (io, location) =>
        readMetastoreViewMetadata(io, location, this.warehouse),
    );
    return updateMetastoreObject(
      base,
      expectedMetadataLocation,
      'View',
      update,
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
      this.warehouse,
      id,
      this.storage !== undefined,
      definitions,
      options,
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
      base,
      expectedMetadataLocation,
      'Function',
      update,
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
