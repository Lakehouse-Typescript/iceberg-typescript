import { awaitWithSignal } from '../../../runtime/abort.js';
import { string } from '../../../metadata/index.js';
import type {
  CatalogListOptions,
  ListTablesOptions,
  Namespace,
  TableIdentifier,
} from '../../types.js';
import { iterateCatalogPages, listCatalogItems } from '../../listing.js';
import { objectRelation, namespaceName } from './common.js';
import type { CatalogObjectKind } from './common.js';
import { catalogPage, decodeCatalogPageToken } from '../page-token.js';
import type { CatalogPageRequest } from '../page-token.js';
import { PostgreSQLCatalogNamespaces } from './namespaces.js';

export class PostgreSQLCatalogObjectListings
  extends PostgreSQLCatalogNamespaces
{
  private async listObjects(
    namespace: Namespace,
    kind: CatalogObjectKind,
  ): Promise<TableIdentifier[]> {
    const name = namespaceName(namespace);
    if (kind === 'function' && !(await this.hasFunctionRelation(this.pool))) {
      await this.requireNamespace(this.pool, name);
      return [];
    }
    const { rows } = await this.pool.query(
      `SELECT table_name FROM ${objectRelation(
        kind)} WHERE catalog_name = $1 AND table_namespace = $2` +
        this.objectFilter(kind) +
        ' ORDER BY table_name',
      [this.name, name],
    );
    if (!rows.length) {
      await this.requireNamespace(this.pool, name);
    }
    return rows.map((row) => ({
      namespace: [...namespace],
      name: string(row.table_name, kind + ' name'),
    }));
  }

  private async listObjectsPage(
    namespace: Namespace,
    kind: CatalogObjectKind,
    options: CatalogPageRequest,
  ): Promise<{
    values: readonly TableIdentifier[];
    nextPageToken: string | null;
  }> {
    options.signal?.throwIfAborted();
    const name = namespaceName(namespace);
    await this.requireNamespace(this.pool, name);
    if (kind === 'function' && !(await this.hasFunctionRelation(this.pool))) {
      return { values: [], nextPageToken: null };
    }
    const scope = JSON.stringify([this.name, kind, name]);
    const after = decodeCatalogPageToken(options.pageToken, scope) ?? '';
    const { rows } = await awaitWithSignal(this.pool.query(
      `SELECT table_name FROM ${objectRelation(kind)} ` +
        'WHERE catalog_name = $1 AND table_namespace = $2' +
        this.objectFilter(kind) +
        ' AND table_name > $3 ORDER BY table_name LIMIT $4',
      [this.name, name, after, options.pageSize + 1],
    ), options.signal);
    return catalogPage(
      rows.map((row) => ({
        namespace: [...namespace],
        name: string(row.table_name, kind + ' name'),
      })),
      options.pageSize,
      scope,
      (value) => value.name,
    );
  }

  listTablesPage(
    namespace: Namespace,
    options: CatalogPageRequest,
  ) {
    return this.listObjectsPage(namespace, 'table', options);
  }

  async listViewsPage(
    namespace: Namespace,
    options: CatalogPageRequest,
  ) {
    await this.requireViewSupport();
    return this.listObjectsPage(namespace, 'view', options);
  }

  listFunctionsPage(
    namespace: Namespace,
    options: CatalogPageRequest,
  ) {
    return this.listObjectsPage(namespace, 'function', options);
  }

  listTables(namespace: Namespace, options: ListTablesOptions = {}) {
    return listCatalogItems(
      options,
      () => this.listObjects(namespace, 'table'),
      (request) => this.listTablesPage(namespace, request),
    );
  }

  iterateTables(
    namespace: Namespace,
    options: ListTablesOptions = {},
  ) {
    return iterateCatalogPages(
      (request) => this.listTablesPage(namespace, request), options,
    );
  }

  listViews(
    namespace: Namespace,
    options: CatalogListOptions = {},
  ) {
    return listCatalogItems(
      options,
      () => this.listObjects(namespace, 'view'),
      (request) => this.listViewsPage(namespace, request),
      () => this.requireViewSupport(),
    );
  }

  async listViewsAcrossCatalog(
    { signal }: { signal?: AbortSignal } = {},
  ): Promise<TableIdentifier[]> {
    await this.requireViewSupport();
    signal?.throwIfAborted();
    const { rows } = await awaitWithSignal(this.pool.query(
      'SELECT table_namespace, table_name FROM ' +
        `${objectRelation('view')} WHERE catalog_name = $1` +
        this.objectFilter('view') +
        ' ORDER BY table_namespace, table_name',
      [this.name],
    ), signal);
    signal?.throwIfAborted();
    return rows.map((row) => {
      const namespace = string(row.table_namespace, 'view namespace');
      return {
        namespace: namespace ? namespace.split('.') : [],
        name: string(row.table_name, 'view name'),
      };
    });
  }

  iterateViews(
    namespace: Namespace,
    options: CatalogListOptions = {},
  ) {
    return iterateCatalogPages(
      (request) => this.listViewsPage(namespace, request), options,
    );
  }

  listFunctions(
    namespace: Namespace,
    options: CatalogListOptions = {},
  ) {
    return listCatalogItems(
      options,
      () => this.listObjects(namespace, 'function'),
      (request) => this.listFunctionsPage(namespace, request),
    );
  }

  iterateFunctions(namespace: Namespace, options: CatalogListOptions = {}) {
    return iterateCatalogPages(
      (request) => this.listFunctionsPage(namespace, request), options,
    );
  }
}
