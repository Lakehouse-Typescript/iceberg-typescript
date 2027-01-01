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
import { assertSQLiteNamespaceLocation } from './locations.js';
import {
  beginSQLiteTransaction,
  hasPendingSQLiteAsyncTransaction,
  isSQLiteAsyncTransactionActive,
  withSQLiteAsyncTransaction,
} from '../async-transaction.js';
import {
  namespaceLocationPropertiesFromRows,
  namespaceLocationsFromNames,
} from '../../locations/namespace-locations.js';
import {
  validatedNamespacePropertyRemovals,
} from '../../catalog/namespace-properties.js';
import {
  namespaceName,
  namespaceProperties,
  storageTransactions,
} from '../database.js';
import type { CatalogObjectKind, StorageTransactionKey } from '../database.js';
import type { CatalogPageRequest } from '../../pagination/page-token.js';
import {
  sqliteNamespaceExists,
  sqliteNamespaceNames,
  sqliteNamespacesPage,
} from './page.js';
import { withSQLiteTransaction } from '../transaction.js';
import { removeSQLiteNamespaceGrants } from
  '../authorization/authorization.js';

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
    return withSQLiteTransaction(
      this.db,
      work,
      writing ? 'immediate' : 'deferred',
    );
  }

  protected async withTransactionAsync<T>(
    work: () => T,
    busyTimeoutMs = this.busyTimeoutMs,
  ): Promise<T> {
    return withSQLiteAsyncTransaction(this.db, async () => {
      this.assertStorageTransactionIdle();
      await beginSQLiteTransaction(this.db, busyTimeoutMs);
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
    return sqliteNamespaceNames(
      this.db, this.name, parent, this.hasFunctionRelation(), limit,
    );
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
    signal?.throwIfAborted();
    const results = namespaceLocationsFromNames({
      names,
      customLocations: locations,
      warehouse: this.warehouse,
      namespaceName,
      limit,
      signal,
    });
    signal?.throwIfAborted();
    return results;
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
    return namespaceLocationPropertiesFromRows(rows);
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
    { signal }: CatalogOperationOptions = {},
  ): Promise<void> {
    signal?.throwIfAborted();
    const key = namespaceName(namespace);
    const entries = namespaceProperties(properties);
    await this.withStorageTransaction(async () => {
      if (this.namespaceExists(namespace)) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS',
          'SQLite catalog namespace already exists ' + key,
        );
      }
      await this.assertNamespaceLocation(
        namespace, properties.location, signal,
      );
    }, () => {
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

  private assertNamespaceLocation(
    namespace: Namespace,
    location: string | undefined,
    signal?: AbortSignal,
  ): Promise<void> {
    return assertSQLiteNamespaceLocation({
      db: this.db, io: this.io, warehouse: this.warehouse, catalog: this.name,
      remote: this.storage !== undefined, typedRecords: this.hasRecordType(),
      existing: this.listNamespaceLocations(), namespace, location, signal,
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
    const removals = validatedNamespacePropertyRemovals(
      updates, change.removals, 'SQLite',
    );
    const apply = () => {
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
      // Other clients may store only user properties for a namespace.
      if (result.removed.length) {
        this.db.prepare(
          'INSERT INTO iceberg_namespace_properties (catalog_name, ' +
            'namespace, property_key, property_value) ' +
            "VALUES (?, ?, 'exists', 'true') " +
            'ON CONFLICT (catalog_name, namespace, property_key) DO NOTHING',
        ).run(this.name, key);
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
    };
    const locationUpdate = updates.find(([name]) => name === 'location');
    if (locationUpdate || removals.includes('location')) {
      return this.withStorageTransaction(async () => {
        if (!this.namespaceExists(namespace)) {
          throw catalogError(
            'CATALOG_NOT_FOUND', 'No such SQLite catalog namespace ' + key,
          );
        }
        await this.assertNamespaceLocation(
          namespace, locationUpdate?.[1], signal,
        );
      }, apply);
    }
    return this.withTransaction(apply);
  }

  async dropNamespace(
    namespace: Namespace,
    {
      signal,
      removeResourceGrants,
    }: CatalogOperationOptions = {},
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
      const dropped = (
        this.db
          .prepare(
            'DELETE FROM iceberg_namespace_properties WHERE catalog_name ' +
              '= ? AND namespace = ?',
          )
          .run(this.name, key).changes !== 0
      );
      if (dropped && removeResourceGrants) {
        removeSQLiteNamespaceGrants(this.db, this.name, namespace);
      }
      return dropped;
    });
  }


}
