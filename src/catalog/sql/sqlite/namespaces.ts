import { catalogCommitConflictError, catalogError } from '../../errors.js';
import type { DatabaseSync, StatementSync } from 'node:sqlite';
import { string } from '../../../metadata/index.js';
import { functionRelation } from '../function.js';
import type {
  CatalogListOptions,
  CatalogNamespaceLocation,
  ListTablesOptions,
  Namespace,
  NamespacePropertyResult,
  NamespacePropertyUpdate,
  TableIdentifier,
} from '../../types.js';
import {
  immediateNamespaceChildren,
  iterateCatalogPages,
  listCatalogItems,
} from '../../listing.js';
import { localFileIO } from '../../../io/local/file-io.js';
import type { WritableFileIO } from '../../../io/file-io.js';
import { metastoreLocation } from '../location.js';
import {
  objectRelation,
  namespaceName,
  namespaceProperties,
  storageTransactions,
} from './common.js';
import type { CatalogObjectKind, StorageTransactionKey } from './common.js';
import type { CatalogPageRequest } from '../page-token.js';
import {
  sqliteNamespaceExists,
  sqliteNamespacesPage,
  sqliteObjectsPage,
} from './pages.js';

export class SQLiteCatalogNamespaces {
  protected closed = false;
  private recordTypeStatement: StatementSync | undefined;

  protected constructor(
    protected readonly db: DatabaseSync,
    private readonly storageTransactionKey: StorageTransactionKey,
    readonly name: string,
    readonly warehouse: string,
    protected readonly strictNamespaces: boolean,
    protected readonly storage?: WritableFileIO,
  ) {}

  protected get io(): WritableFileIO {
    return this.storage ?? localFileIO;
  }

  protected get storageTransaction(): Promise<unknown> | undefined {
    return storageTransactions.get(this.storageTransactionKey)?.completion;
  }

  private get holdsStorageTransaction(): boolean {
    const state = storageTransactions.get(this.storageTransactionKey);
    return state?.active === this.db;
  }

  close(): void {
    if (this.closed) {
      return;
    }
    if (this.holdsStorageTransaction) {
      throw catalogCommitConflictError(
        'SQLite catalog is busy with metadata storage',
      );
    }
    this.db.close();
    this.closed = true;
  }

  protected withTransaction<T>(work: () => T, writing = true): T {
    if (writing) {
      this.assertStorageTransactionIdle();
    } else if (this.holdsStorageTransaction) {
      return work();
    }
    this.db.exec(writing ? 'BEGIN IMMEDIATE' : 'BEGIN');
    try {
      const result = work();
      this.db.exec('COMMIT');
      return result;
    } catch (error) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        /* SQLite can roll back failed statements itself. */
      }
      throw error;
    }
  }

  protected assertStorageTransactionIdle(): void {
    if (storageTransactions.get(this.storageTransactionKey)?.active) {
      throw catalogCommitConflictError(
        'SQLite catalog is busy with metadata storage',
      );
    }
  }

  protected withStorageTransaction<T, Result>(
    prepare: () => Promise<T>,
    finish: (prepared: T) => Result,
  ): Promise<Result> {
    const key = this.storageTransactionKey;
    const state = storageTransactions.get(key) ?? {};
    const previous = state.completion;
    const transaction = (async () => {
      await previous?.catch(() => {});
      this.db.exec('BEGIN IMMEDIATE');
      state.active = this.db;
      try {
        const prepared = await prepare();
        const result = finish(prepared);
        this.db.exec('COMMIT');
        return result;
      } catch (error) {
        try {
          this.db.exec('ROLLBACK');
        } catch {
          /* SQLite can roll back failed statements itself. */
        }
        throw error;
      } finally {
        delete state.active;
      }
    })();
    state.completion = transaction;
    storageTransactions.set(key, state);
    return transaction.finally(() => {
      if (state.completion === transaction) {
        storageTransactions.delete(key);
      }
    });
  }

  protected hasRecordType(): boolean {
    const statement = (this.recordTypeStatement ??= this.db.prepare(
      "SELECT 1 FROM pragma_table_info('iceberg_tables') WHERE name = " +
        "'iceberg_type' LIMIT 1",
    ));
    return statement.get() !== undefined;
  }

  upgradeSchema(): boolean {
    return this.withTransaction(() => {
      if (this.hasRecordType()) {
        return false;
      }
      this.db.exec(
        'ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5)',
      );
      return true;
    });
  }

  protected objectFilter(kind: CatalogObjectKind): string {
    if (kind === 'function') {
      return '';
    }
    const hasType = this.hasRecordType();
    if (kind === 'view') {
      if (!hasType) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'SQLite catalog views require JDBC schema v1. Call ' +
            'upgradeSchema() to enable views',
        );
      }
      return " AND iceberg_type = 'VIEW'";
    }
    return hasType
      ? " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)"
      : '';
  }

  protected hasFunctionRelation(): boolean {
    return (
      this.db
        .prepare(
          "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?",
        )
        .get(functionRelation) !== undefined
    );
  }

  protected namespaces(parent: string, limit?: number): string[] {
    const prefix = parent ? parent + '.' : '';
    const functions = this.hasFunctionRelation();
    const parameters = [this.name, parent, prefix, prefix];
    return this.db
      .prepare(
        'SELECT table_namespace AS name FROM iceberg_tables ' +
          ('WHERE catalog_name = ? AND (table_namespace = ? OR ' +
            'substr(table_namespace, 1, length(?)) = ?) ') +
          'UNION SELECT table_namespace AS name FROM ' +
          'iceberg_catalog_deleted_tabulars ' +
          ('WHERE catalog_name = ? AND (table_namespace = ? OR ' +
            'substr(table_namespace, 1, length(?)) = ?) ') +
          'UNION SELECT namespace AS name FROM iceberg_namespace_properties ' +
          ('WHERE catalog_name = ? AND (namespace = ? OR ' +
            'substr(namespace, 1, length(?)) = ?) ') +
          (functions
            ? `UNION SELECT table_namespace AS name FROM ${functionRelation} ` +
              ('WHERE catalog_name = ? AND (table_namespace = ? OR ' +
                'substr(table_namespace, 1, length(?)) = ?) ')
            : '') +
          'ORDER BY name' + (limit === undefined ? '' : ' LIMIT ?'),
      )
      .all(
        ...parameters,
        ...parameters,
        ...parameters,
        ...(functions ? parameters : []),
        ...(limit === undefined ? [] : [limit]),
      )
      .map((row) => string(row.name, 'namespace name'));
  }

  namespaceExists(namespace: Namespace): boolean {
    const name = namespaceName(namespace);
    return sqliteNamespaceExists(
      this.db, this.name, name, this.hasFunctionRelation(),
    );
  }

  listNamespaceLocations(
    { signal, limit }: { signal?: AbortSignal; limit?: number } = {},
  ): CatalogNamespaceLocation[] {
    signal?.throwIfAborted();
    const names = this.namespaces('', limit);
    const rows = names.length
      ? this.db.prepare(
        'SELECT namespace, property_value FROM ' +
          'iceberg_namespace_properties WHERE catalog_name = ? ' +
          "AND property_key = 'location'",
      ).all(this.name)
      : [];
    const locations = new Map(rows.map((row) => [
      string(row.namespace, 'namespace'),
      string(row.property_value, 'namespace location'),
    ]));
    const namespaces = new Map<string, Namespace>();
    namespaceNames: for (const name of names) {
      signal?.throwIfAborted();
      if (!name) {
        continue;
      }
      const parts = name.split('.');
      for (let length = 1; length <= parts.length; length += 1) {
        const namespace = parts.slice(0, length);
        const key = namespaceName(namespace);
        if (!namespaces.has(key)) {
          namespaces.set(key, namespace);
          if (limit !== undefined && namespaces.size >= limit) {
            break namespaceNames;
          }
        }
      }
    }
    signal?.throwIfAborted();
    return Array.from(namespaces, ([key, namespace]) => ({
      namespace,
      location: locations.get(key) ?? metastoreLocation(
        this.warehouse,
        ...namespace,
      ),
    }));
  }

  listNamespaceLocationProperties(
    { signal, limit }: { signal?: AbortSignal; limit?: number } = {},
  ): CatalogNamespaceLocation[] {
    signal?.throwIfAborted();
    const rows = this.db.prepare(
      'SELECT namespace, property_value FROM ' +
        'iceberg_namespace_properties WHERE catalog_name = ? ' +
        "AND property_key = 'location' ORDER BY namespace" +
        (limit === undefined ? '' : ' LIMIT ?'),
    ).all(this.name, ...(limit === undefined ? [] : [limit]));
    signal?.throwIfAborted();
    return rows.map((row) => ({
      namespace: string(row.namespace, 'namespace').split('.'),
      location: string(row.property_value, 'namespace location'),
    }));
  }

  listNamespaces(
    parent: Namespace = [],
    options: CatalogListOptions = {},
  ) {
    const name = namespaceName(parent);
    return listCatalogItems(options, () => {
      const names = this.namespaces(name);
      if (name && !names.length) {
        throw catalogError(
          'CATALOG_NOT_FOUND', 'No such SQLite catalog namespace ' + name,
        );
      }
      return immediateNamespaceChildren(parent, name, names);
    }, (request) => this.listNamespacesPage(parent, request));
  }

  listNamespacesPage(
    parent: Namespace,
    options: CatalogPageRequest,
  ): {
    values: readonly Namespace[];
    nextPageToken: string | null;
  } {
    return sqliteNamespacesPage(
      this.db,
      this.name,
      parent,
      options,
      this.hasFunctionRelation(),
    );
  }

  iterateNamespaces(
    parent: Namespace = [],
    options: CatalogListOptions = {},
  ) {
    return iterateCatalogPages(
      (request) => this.listNamespacesPage(parent, request), options,
    );
  }

  createNamespace(
    namespace: Namespace,
    properties: Readonly<Record<string, string>> = {},
    { signal }: { signal?: AbortSignal } = {},
  ): void {
    signal?.throwIfAborted();
    const key = namespaceName(namespace);
    const entries = namespaceProperties(properties);
    this.withTransaction(() => {
      if (this.namespaceExists(namespace)) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS',
          'SQLite catalog namespace already exists ' + key,
        );
      }
      const insert = this.db.prepare(
        'INSERT INTO iceberg_namespace_properties (catalog_name, ' +
          'namespace, property_key, property_value) VALUES (?, ?, ?, ?)',
      );
      insert.run(this.name, key, 'exists', 'true');
      for (const [name, value] of entries) {
        insert.run(this.name, key, name, value);
      }
    });
  }

  loadNamespace(namespace: Namespace): Record<string, string> {
    const key = namespaceName(namespace);
    if (!this.namespaceExists(namespace)) {
      throw catalogError(
        'CATALOG_NOT_FOUND',
        'No such SQLite catalog namespace ' + key,
      );
    }
    const properties = this.db
      .prepare(
        'SELECT property_key, property_value FROM ' +
          'iceberg_namespace_properties WHERE catalog_name = ? AND ' +
          "namespace = ? AND property_key <> 'exists'",
      )
      .all(this.name, key);
    const entries = properties.map((row): [string, string] => [
      string(row.property_key, 'property key'),
      string(row.property_value, 'property value'),
    ]);
    return {
      location: metastoreLocation(this.warehouse, ...namespace),
      ...Object.fromEntries(entries),
    };
  }

  protected namespacePropertiesForTable(
    namespace: Namespace,
  ): Record<string, string> {
    if (!this.strictNamespaces && !this.namespaceExists(namespace)) {
      return {};
    }
    return this.loadNamespace(namespace);
  }

  updateNamespaceProperties(
    namespace: Namespace,
    change: NamespacePropertyUpdate,
  ): NamespacePropertyResult {
    const key = namespaceName(namespace);
    const updates = namespaceProperties(change.updates ?? {});
    const removals = [...new Set(change.removals ?? [])];
    if (removals.includes('exists')) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Cannot remove the SQLite namespace existence property',
      );
    }
    const removedKeys = new Set(removals);
    if (updates.some(([name]) => removedKeys.has(name))) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'A namespace property cannot be updated and removed together',
      );
    }
    return this.withTransaction(() => {
      if (!this.namespaceExists(namespace)) {
        throw catalogError(
          'CATALOG_NOT_FOUND',
          'No such SQLite catalog namespace ' + key,
        );
      }
      const result: NamespacePropertyResult = {
        updated: [],
        removed: [],
        missing: [],
      };
      const remove = this.db.prepare(
        'DELETE FROM iceberg_namespace_properties WHERE catalog_name = ? ' +
          'AND namespace = ? AND property_key = ?',
      );
      for (const name of removals) {
        (remove.run(this.name, key, name).changes
          ? result.removed
          : result.missing
        ).push(name);
      }
      const upsert = this.db.prepare(
        'INSERT INTO iceberg_namespace_properties (catalog_name, ' +
          'namespace, property_key, property_value) VALUES (?, ?, ?, ?) ' +
          ('ON CONFLICT (catalog_name, namespace, property_key) DO UPDATE ' +
            'SET property_value = excluded.property_value'),
      );
      for (const [name, value] of updates) {
        upsert.run(this.name, key, name, value);
        result.updated.push(name);
      }
      return result;
    });
  }

  dropNamespace(namespace: Namespace): boolean {
    const key = namespaceName(namespace);
    if (!key) {
      throw catalogError(
        'INVALID_OPERATION',
        'Cannot drop the SQLite catalog root namespace',
      );
    }
    return this.withTransaction(() => {
      const names = this.namespaces(key);
      if (
        names.some((name) => name !== key) ||
        this.db
          .prepare(
            'SELECT 1 FROM iceberg_tables WHERE catalog_name = ? AND ' +
              'table_namespace = ? UNION ALL ' +
              'SELECT 1 FROM iceberg_catalog_deleted_tabulars WHERE ' +
              'catalog_name = ? AND table_namespace = ? LIMIT 1',
          )
          .get(this.name, key, this.name, key) ||
        (this.hasFunctionRelation() &&
          this.db
            .prepare(
              `SELECT 1 FROM ${functionRelation
                } WHERE catalog_name = ? AND table_namespace = ? LIMIT 1`,
            )
            .get(this.name, key))
      ) {
        throw catalogError(
          'NAMESPACE_NOT_EMPTY',
          'SQLite catalog namespace is not empty ' + key,
        );
      }
      return (
        this.db
          .prepare(
            'DELETE FROM iceberg_namespace_properties WHERE catalog_name ' +
              '= ? AND namespace = ?',
          )
          .run(this.name, key).changes !== 0
      );
    });
  }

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

  listTables(namespace: Namespace, options: ListTablesOptions = {}) {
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
