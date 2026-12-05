import { awaitWithSignal } from '../../../../runtime/abort.js';
import { string } from '../../../../metadata/index.js';
import type {
  CatalogListOptions,
  ListTablesOptions,
  Namespace,
  TableIdentifier,
} from '../../../types.js';
import { iterateCatalogPages, listCatalogItems } from '../../../listing.js';
import {
  namespaceDescendantPattern,
  namespaceName,
  objectRelation,
} from '../database.js';
import type { CatalogObjectKind } from '../database.js';
import {
  catalogPage,
  decodeCatalogPageToken,
} from '../../pagination/page-token.js';
import type { CatalogPageRequest } from '../../pagination/page-token.js';
import { PostgreSQLCatalogNamespaces } from '../namespaces/index.js';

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
    const rows = await this.queryObjectsWithNamespace(name, kind);
    if (rows[0]?.namespace_exists !== true) {
      await this.requireNamespace(this.pool, name);
    }
    return rows.flatMap((row) => {
      if (typeof row.table_name !== 'string') {
        return [];
      }
      return [{
        namespace: [...namespace],
        name: string(row.table_name, kind + ' name'),
      }];
    });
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
    if (kind === 'function' && !(await this.hasFunctionRelation(this.pool))) {
      await this.requireNamespace(this.pool, name);
      return { values: [], nextPageToken: null };
    }
    const scope = JSON.stringify([this.name, kind, name]);
    let after: string;
    try {
      after = decodeCatalogPageToken(options.pageToken, scope) ?? '';
    } catch (error) {
      await this.requireNamespace(this.pool, name);
      throw error;
    }
    const rows = await this.queryObjectsWithNamespace(name, kind, {
      after,
      limit: options.pageSize + 1,
      ...(options.signal !== undefined && { signal: options.signal }),
    });
    if (rows[0]?.namespace_exists !== true) {
      await this.requireNamespace(this.pool, name);
    }
    return catalogPage(
      rows.flatMap((row) => {
        if (typeof row.table_name !== 'string') {
          return [];
        }
        return [{
          namespace: [...namespace],
          name: string(row.table_name, kind + ' name'),
        }];
      }),
      options.pageSize,
      scope,
      (value) => value.name,
    );
  }

  private async queryObjectsWithNamespace(
    name: string,
    kind: CatalogObjectKind,
    options: {
      after?: string;
      limit?: number;
      signal?: AbortSignal | undefined;
    } = {},
  ): Promise<Record<string, unknown>[]> {
    const namespacePattern = namespaceDescendantPattern(
      name ? name + '.' : '',
    );
    const afterClause = options.after === undefined
      ? ''
      : ' AND table_name > $4';
    const limitClause = options.limit === undefined
      ? ''
      : ` LIMIT $${options.after === undefined ? 4 : 5}`;
    const namespaceSources = [
      'SELECT 1 FROM iceberg_catalog_deleted_tabulars ' +
        'WHERE catalog_name = $1 AND ' +
        "(table_namespace = $2 OR table_namespace LIKE $3 ESCAPE '!')",
      'SELECT 1 FROM iceberg_namespace_properties ' +
        'WHERE catalog_name = $1 AND ' +
        "(namespace = $2 OR namespace LIKE $3 ESCAPE '!')",
    ].join(' UNION ALL ');
    const namespacePresence = name
      ? 'SELECT CASE WHEN EXISTS (' +
        'SELECT 1 FROM iceberg_tables WHERE catalog_name = $1 AND ' +
        "(table_namespace = $2 OR table_namespace LIKE $3 ESCAPE '!')" +
        ') THEN TRUE ELSE EXISTS (' + namespaceSources + ') END AS found'
      : 'SELECT TRUE AS found';
    const query =
      'WITH object_items AS (SELECT table_name FROM ' +
      `${objectRelation(kind)} WHERE catalog_name = $1` +
      ' AND table_namespace = $2' +
      this.objectFilter(kind) + afterClause + ' ORDER BY table_name' +
      limitClause +
      '), namespace_presence AS (' + namespacePresence + ') ' +
      'SELECT object_items.table_name, ' +
      'namespace_presence.found AS namespace_exists ' +
      'FROM namespace_presence LEFT JOIN object_items ON TRUE ' +
      'ORDER BY object_items.table_name';
    const parameters: unknown[] = [this.name, name, namespacePattern];
    if (options.after !== undefined) {
      parameters.push(options.after);
    }
    if (options.limit !== undefined) {
      parameters.push(options.limit);
    }
    const queryName = [
      'iceberg_objects',
      kind,
      name ? 'namespace' : 'root',
      options.after === undefined ? 'first' : 'after',
      options.limit === undefined ? 'unbounded' : 'limited',
      this.typedRecords ? 'typed' : 'legacy',
    ].join('_');
    const result = this.pool.queryNamed
      ? this.pool.queryNamed(queryName, query, parameters)
      : this.pool.query(query, parameters);
    const { rows } = options.signal
      ? await awaitWithSignal(result, options.signal)
      : await result;
    return rows;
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

  async listTables(
    namespace: Namespace,
    options: ListTablesOptions = {},
  ): Promise<TableIdentifier[]> {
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
