import { catalogError } from '../../../errors.js';
import { string } from '../../../../metadata/index.js';
import type {
  CatalogListOptions,
  ListTablesOptions,
  Namespace,
  TableIdentifier,
} from '../../../types.js';
import { iterateCatalogPages, listCatalogItems } from '../../../listing.js';
import { objectRelation, namespaceName } from '../database.js';
import type { CatalogObjectKind } from '../database.js';
import type { CatalogPageRequest } from '../../pagination/page-token.js';
import { sqliteObjectsPage } from '../namespaces/page.js';
import { SQLiteCatalogNamespaces } from '../namespaces/index.js';

export class SQLiteCatalogObjectListings extends SQLiteCatalogNamespaces {
  private listObjectsPage(
    namespace: Namespace,
    kind: CatalogObjectKind,
    options: CatalogPageRequest,
  ) {
    return sqliteObjectsPage(
      this.db,
      this.name,
      namespace,
      kind,
      this.objectFilter(kind),
      this.hasFunctionRelation(),
      options,
    );
  }

  private listObjects(
    namespace: Namespace,
    kind: CatalogObjectKind,
  ): TableIdentifier[] {
    const filter = this.objectFilter(kind);
    if (!this.namespaceExists(namespace)) {
      throw catalogError(
        'CATALOG_NOT_FOUND',
        'No such SQLite catalog namespace ' + namespaceName(namespace),
      );
    }
    if (kind === 'function' && !this.hasFunctionRelation()) {
      return [];
    }
    return this.db
      .prepare(
        `SELECT table_name FROM ${objectRelation(
          kind)} WHERE catalog_name = ? AND table_namespace = ?` +
          filter +
          ' ORDER BY table_name',
      )
      .all(this.name, namespaceName(namespace))
      .map((row) => ({
        namespace: [...namespace],
        name: string(row.table_name, kind + ' name'),
      }));
  }

  async listTables(
    namespace: Namespace,
    options: ListTablesOptions = {},
  ): Promise<TableIdentifier[]> {
    return listCatalogItems(options,
      () => this.listObjects(namespace, 'table'),
      (request) => this.listTablesPage(namespace, request));
  }

  listTablesPage(namespace: Namespace, options: CatalogPageRequest) {
    return this.listObjectsPage(namespace, 'table', options);
  }

  iterateTables(namespace: Namespace, options: ListTablesOptions = {}) {
    return iterateCatalogPages((request) =>
      this.listTablesPage(namespace, request), options);
  }

  listViews(namespace: Namespace, options: CatalogListOptions = {}) {
    return listCatalogItems(options,
      () => this.listObjects(namespace, 'view'),
      (request) => this.listViewsPage(namespace, request));
  }

  listViewsAcrossCatalog(
    { signal }: { signal?: AbortSignal } = {},
  ): TableIdentifier[] {
    signal?.throwIfAborted();
    const rows = this.db.prepare(
      'SELECT table_namespace, table_name FROM ' +
        'iceberg_tables WHERE catalog_name = ?' +
        this.objectFilter('view') +
        ' ORDER BY table_namespace, table_name',
    ).all(this.name);
    signal?.throwIfAborted();
    return rows.map((row) => {
      const namespace = string(row.table_namespace, 'view namespace');
      return {
        namespace: namespace ? namespace.split('.') : [],
        name: string(row.table_name, 'view name'),
      };
    });
  }

  listViewsPage(namespace: Namespace, options: CatalogPageRequest) {
    return this.listObjectsPage(namespace, 'view', options);
  }

  iterateViews(namespace: Namespace, options: CatalogListOptions = {}) {
    return iterateCatalogPages((request) =>
      this.listViewsPage(namespace, request), options);
  }

  listFunctions(namespace: Namespace, options: CatalogListOptions = {}) {
    return listCatalogItems(options,
      () => this.listObjects(namespace, 'function'),
      (request) => this.listFunctionsPage(namespace, request));
  }

  listFunctionsPage(namespace: Namespace, options: CatalogPageRequest) {
    return this.listObjectsPage(namespace, 'function', options);
  }

  iterateFunctions(namespace: Namespace, options: CatalogListOptions = {}) {
    return iterateCatalogPages((request) =>
      this.listFunctionsPage(namespace, request), options);
  }
}
