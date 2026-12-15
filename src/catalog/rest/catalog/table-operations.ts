import { catalogError } from '../../errors.js';
import type { TableIdentifier } from '../../types.js';
import type { DropTableOptions } from '../../api.js';
import type {
  RestLoadOptions,
  RestUnregisterTableResult,
} from '../types.js';
import { dropTableIfPresent } from './drop-table.js';
import { CatalogConnection } from './connection.js';

export abstract class CatalogTableOperations extends CatalogConnection {
  async tableExists(
    id: TableIdentifier,
    options: RestLoadOptions = {},
  ): Promise<boolean> {
    return this.objectExists('/tables/{table}', this.table(id), options);
  }

  async renameTable(
    source: TableIdentifier,
    destination: TableIdentifier,
    { signal }: RestLoadOptions = {},
  ): Promise<void> {
    await this.transport.request(
      'POST',
      `v1${this.prefix}/tables/rename`,
      {},
      { source, destination },
      { errorOperation: 'create', signal, commit: true },
    );
  }

  async dropTable(
    id: TableIdentifier,
    { purge, signal }: DropTableOptions = {},
  ): Promise<boolean> {
    return dropTableIfPresent(() => this.transport.request(
      'DELETE', this.table(id), { purgeRequested: String(purge ?? false) },
      undefined, { errorOperation: 'catalog', signal, commit: true },
    ));
  }

  async unregisterTable(
    id: TableIdentifier,
    { signal }: RestLoadOptions = {},
  ): Promise<RestUnregisterTableResult> {
    this.requireEndpoint('POST',
      '/namespaces/{namespace}/tables/{table}/unregister', false,
      'table unregistration');
    const result = this.tables.parse(
      id,
      await this.transport.request(
        'POST', this.table(id) + '/unregister', {}, undefined,
        { errorOperation: 'catalog', signal, commit: true },
      ),
    );
    if (!result.metadataLocation?.trim()) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Missing unregistered table metadata location',
      );
    }
    return {
      metadataLocation: result.metadataLocation,
      metadata: result.metadata,
    };
  }
}
