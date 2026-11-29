import { IcebergError } from '../../../errors.js';
import type { DatabaseSync, StatementSync } from 'node:sqlite';
import { CommitConflictError } from '../../../table/local/metadata.js';
import { string } from '../../../metadata/index.js';
import { functionRelation } from '../function.js';
import type {
  ListTablesOptions,
  Namespace,
  NamespacePropertyResult,
  NamespacePropertyUpdate,
  TableIdentifier,
} from '../../types.js';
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
      throw new CommitConflictError(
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
      throw new CommitConflictError(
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
        throw new IcebergError(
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

  protected namespaces(parent: string): string[] {
    const prefix = parent ? parent + '.' : '';
    const functions = this.hasFunctionRelation();
    const parameters = [this.name, parent, prefix, prefix];
    return this.db
      .prepare(
        'SELECT table_namespace AS name FROM iceberg_tables ' +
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
          'ORDER BY name',
      )
      .all(...parameters, ...parameters, ...(functions ? parameters : []))
      .map((row) => string(row.name, 'namespace name'));
  }

  namespaceExists(namespace: Namespace): boolean {
    const name = namespaceName(namespace);
    return !name || this.namespaces(name).length > 0;
  }

  listNamespaces(
    parent: Namespace = [],
    { signal }: { signal?: AbortSignal } = {},
  ): string[][] {
    signal?.throwIfAborted();
    const name = namespaceName(parent);
    const names = this.namespaces(name);
    if (name && !names.length) {
      throw new IcebergError(
        'CATALOG_NOT_FOUND',
        'No such SQLite catalog namespace ' + name,
      );
    }
    return [
      ...new Set(
        names
          .filter((candidate) => candidate !== name)
          .map((candidate) =>
            candidate
              .split('.')
              .slice(0, parent.length + 1)
              .join('.'),
          ),
      ),
    ].map((child) => child.split('.'));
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
        throw new IcebergError(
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
      throw new IcebergError(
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

  updateNamespaceProperties(
    namespace: Namespace,
    change: NamespacePropertyUpdate,
  ): NamespacePropertyResult {
    const key = namespaceName(namespace);
    const updates = namespaceProperties(change.updates ?? {});
    const removals = [...new Set(change.removals ?? [])];
    if (removals.includes('exists')) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Cannot remove the SQLite namespace existence property',
      );
    }
    const removedKeys = new Set(removals);
    if (updates.some(([name]) => removedKeys.has(name))) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'A namespace property cannot be updated and removed together',
      );
    }
    return this.withTransaction(() => {
      if (!this.namespaceExists(namespace)) {
        throw new IcebergError(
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
      throw new IcebergError(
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
              'table_namespace = ? LIMIT 1',
          )
          .get(this.name, key) ||
        (this.hasFunctionRelation() &&
          this.db
            .prepare(
              `SELECT 1 FROM ${functionRelation
                } WHERE catalog_name = ? AND table_namespace = ? LIMIT 1`,
            )
            .get(this.name, key))
      ) {
        throw new IcebergError(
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

  private listObjects(
    namespace: Namespace,
    kind: CatalogObjectKind,
  ): TableIdentifier[] {
    const filter = this.objectFilter(kind);
    if (!this.namespaceExists(namespace)) {
      throw new IcebergError(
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
    { signal }: ListTablesOptions = {},
  ): Promise<TableIdentifier[]> {
    signal?.throwIfAborted();
    return this.listObjects(namespace, 'table');
  }

  async *iterateTables(
    namespace: Namespace,
    options: ListTablesOptions = {},
  ): AsyncGenerator<TableIdentifier, void, unknown> {
    for (const table of await this.listTables(namespace, options)) {
      options.signal?.throwIfAborted();
      yield table;
    }
  }

  listViews(namespace: Namespace): TableIdentifier[] {
    return this.listObjects(namespace, 'view');
  }

  listFunctions(namespace: Namespace): TableIdentifier[] {
    return this.listObjects(namespace, 'function');
  }
}
