import { catalogCommitConflictError, catalogError } from '../../../errors.js';
import type { DatabaseSync, StatementSync } from 'node:sqlite';
import { string } from '../../../../metadata/index.js';
import { functionRelation } from '../../catalog/function.js';
import type {
  CatalogListOptions,
  CatalogNamespaceLocation,
  CatalogOperationOptions,
  Namespace,
  NamespacePropertyResult,
  NamespacePropertyUpdate,
} from '../../../types.js';
import {
  immediateNamespaceChildren,
  iterateCatalogPages,
  listCatalogItems,
} from '../../../listing.js';
import { localFileIO } from '../../../../io/local/file-io.js';
import type { WritableFileIO } from '../../../../io/files/file-io.js';
import { metastoreLocation } from '../../locations/location.js';
import {
  beginSQLiteTransaction,
  hasPendingSQLiteAsyncTransaction,
  isSQLiteAsyncTransactionActive,
  withSQLiteAsyncTransaction,
} from '../async-transaction.js';
import {
  namespaceName,
  namespaceProperties,
  storageTransactions,
} from '../database.js';
import type { CatalogObjectKind, StorageTransactionKey } from '../database.js';
import type { CatalogPageRequest } from '../../pagination/page-token.js';
import {
  sqliteNamespaceExists,
  sqliteNamespacesPage,
} from './page.js';

export class SQLiteCatalogNamespaces {
  protected closed = false;
  private recordTypeStatement: StatementSync | undefined;

  protected constructor(
    protected readonly db: DatabaseSync,
    private readonly storageTransactionKey: StorageTransactionKey,
    readonly name: string,
    readonly warehouse: string,
    protected readonly strictNamespaces: boolean,
    protected readonly busyTimeoutMs: number,
    protected readonly storage?: WritableFileIO,
  ) {}

  protected get io(): WritableFileIO {
    return this.storage ?? localFileIO;
  }

  protected get storageTransaction(): Promise<unknown> | undefined {
    return storageTransactions.get(this.storageTransactionKey)?.completion;
  }

  protected get holdsStorageTransaction(): boolean {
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
    if (hasPendingSQLiteAsyncTransaction(this.db)) {
      throw catalogCommitConflictError(
        'SQLite catalog is busy with an asynchronous transaction',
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
    if (isSQLiteAsyncTransactionActive(this.db)) {
      throw catalogCommitConflictError(
        'SQLite catalog is busy with an asynchronous transaction',
      );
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

  protected async withTransactionAsync<T>(work: () => T): Promise<T> {
    return withSQLiteAsyncTransaction(this.db, async () => {
      this.assertStorageTransactionIdle();
      await beginSQLiteTransaction(this.db, this.busyTimeoutMs);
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
    });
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
      return withSQLiteAsyncTransaction(this.db, async () => {
        await beginSQLiteTransaction(this.db, this.busyTimeoutMs);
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
      });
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

  async listNamespaces(
    parent: Namespace = [],
    options: CatalogListOptions = {},
  ): Promise<Namespace[]> {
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

  async createNamespace(
    namespace: Namespace,
    properties: Readonly<Record<string, string>> = {},
    { signal }: { signal?: AbortSignal } = {},
  ): Promise<void> {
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

  async loadNamespace(
    namespace: Namespace,
    { signal }: CatalogOperationOptions = {},
  ): Promise<Record<string, string>> {
    signal?.throwIfAborted();
    return this.loadNamespaceSync(namespace);
  }

  private loadNamespaceSync(namespace: Namespace): Record<string, string> {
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
    return this.loadNamespaceSync(namespace);
  }

  async updateNamespaceProperties(
    namespace: Namespace,
    change: NamespacePropertyUpdate,
    { signal }: CatalogOperationOptions = {},
  ): Promise<NamespacePropertyResult> {
    signal?.throwIfAborted();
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

  async dropNamespace(
    namespace: Namespace,
    { signal }: CatalogOperationOptions = {},
  ): Promise<boolean> {
    signal?.throwIfAborted();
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


}
