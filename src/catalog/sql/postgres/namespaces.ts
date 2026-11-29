import { IcebergError } from '../../../errors.js';
import { awaitWithSignal } from '../../../runtime/abort.js';
import { LocalCommitUnknownError } from '../../../table/local/metadata.js';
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
  namespacePropertyKey,
  namespacePropertyInsert,
  hasRecordType,
  objectRelation,
  objectKey,
  namespaceName,
  propertyUpdates,
  transaction,
} from './common.js';
import type {
  PostgreSQLQueries,
  PostgreSQLClient,
  PostgreSQLPool,
  TableKey,
  CatalogObjectKind,
} from './common.js';

export class PostgreSQLCatalogNamespaces {
  protected constructor(
    protected readonly pool: PostgreSQLPool,
    readonly name: string,
    readonly warehouse: string,
    protected readonly strictNamespaces: boolean,
    protected typedRecords: boolean,
    protected readonly storage?: WritableFileIO,
  ) {}

  protected get io(): WritableFileIO {
    return this.storage ?? localFileIO;
  }

  protected objectFilter(kind: CatalogObjectKind): string {
    if (kind === 'function') {
      return '';
    }
    if (kind === 'view') {
      return " AND iceberg_type = 'VIEW'";
    }
    if (this.typedRecords) {
      return " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)";
    }
    // Java can add the type column while a v0 catalog is still running.
    return " AND coalesce(to_jsonb(iceberg_tables)->>'iceberg_type', " +
      "'TABLE') = 'TABLE'";
  }

  async upgradeSchema(): Promise<boolean> {
    const updated = await transaction(this.pool, async (client) => {
      await client.query('LOCK TABLE iceberg_tables IN ACCESS EXCLUSIVE MODE');
      if ((await client.query(hasRecordType)).rows.length) {
        return false;
      }
      await client.query(
        'ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5)',
      );
      return true;
    });
    this.typedRecords = true;
    return updated;
  }

  protected async requireViewSupport(): Promise<void> {
    if (this.typedRecords) {
      return;
    }
    if (!(await this.pool.query(hasRecordType)).rows.length) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'PostgreSQL catalog views require JDBC schema v1. Call ' +
          'upgradeSchema() to enable views',
      );
    }
    this.typedRecords = true;
  }

  protected key(id: TableIdentifier): TableKey {
    return objectKey(this.name, id);
  }

  protected changeNamespace<T>(
    work: (client: PostgreSQLClient) => Promise<T>,
    metadataLocation?: string,
  ): Promise<T> {
    return transaction(
      this.pool,
      async (client) => {
        await client.query(
          "SELECT pg_advisory_xact_lock(hashtext('Iceberg JDBC namespace " +
            "changes'), hashtext(current_schema() || '.' || $1))",
          [this.name],
        );
        return work(client);
      },
      metadataLocation === undefined
        ? undefined
        : (cause) => new LocalCommitUnknownError(metadataLocation, cause),
    );
  }

  protected async hasFunctionRelation(db: PostgreSQLQueries): Promise<boolean> {
    return (
      (
        await db.query('SELECT to_regclass($1) IS NOT NULL AS ready', [
          functionRelation,
        ])
      ).rows[0]?.ready === true
    );
  }

  private async namespaces(
    db: PostgreSQLQueries,
    parent: string,
    first = false,
  ): Promise<string[]> {
    const functions = await this.hasFunctionRelation(db);
    const { rows } = await db.query(
      'SELECT table_namespace AS name FROM iceberg_tables WHERE ' +
        'catalog_name = $1 ' +
        ('AND (table_namespace = $2 OR left(table_namespace, length($3)) ' +
          '= $3) ') +
        (first ? 'UNION ALL ' : 'UNION ') +
        ('SELECT namespace AS name FROM iceberg_namespace_properties ' +
          'WHERE catalog_name = $1 ') +
        'AND (namespace = $2 OR left(namespace, length($3)) = $3) ' +
        (functions
          ? (first ? 'UNION ALL ' : 'UNION ') +
            `SELECT table_namespace AS name FROM ${functionRelation
              } WHERE catalog_name = $1 ` +
            ('AND (table_namespace = $2 OR left(table_namespace, ' +
              'length($3)) = $3)')
          : '') +
        (first ? ' LIMIT 1' : ' ORDER BY name'),
      [this.name, parent, parent ? parent + '.' : ''],
    );
    return rows.map((row) => string(row.name, 'namespace'));
  }

  private async hasNamespace(
    db: PostgreSQLQueries,
    name: string,
  ): Promise<boolean> {
    return !name || (await this.namespaces(db, name, true)).length > 0;
  }

  protected async requireNamespace(
    db: PostgreSQLQueries,
    name: string,
  ): Promise<void> {
    if (!(await this.hasNamespace(db, name))) {
      throw new IcebergError(
        'CATALOG_NOT_FOUND',
        'No such PostgreSQL namespace ' + name,
      );
    }
  }

  namespaceExists(namespace: Namespace): Promise<boolean> {
    return this.hasNamespace(this.pool, namespaceName(namespace));
  }

  async listNamespaces(
    parent: Namespace = [],
    { signal }: { signal?: AbortSignal } = {},
  ): Promise<string[][]> {
    signal?.throwIfAborted();
    const name = namespaceName(parent);
    const names = await awaitWithSignal(
      this.namespaces(this.pool, name), signal,
    );
    if (name && !names.length) {
      throw new IcebergError(
        'CATALOG_NOT_FOUND',
        'No such PostgreSQL namespace ' + name,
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

  async createNamespace(
    namespace: Namespace,
    properties: Readonly<Record<string, string>> = {},
    { signal }: { signal?: AbortSignal } = {},
  ): Promise<void> {
    signal?.throwIfAborted();
    const name = namespaceName(namespace);
    const entries = Object.fromEntries([
      ['exists', 'true'],
      ...propertyUpdates(properties),
    ]);
    await this.changeNamespace(async (client) => {
      if (await this.hasNamespace(client, name)) {
        throw new IcebergError(
          'CATALOG_ALREADY_EXISTS',
          'PostgreSQL namespace already exists ' + name,
        );
      }
      signal?.throwIfAborted();
      await client.query(namespacePropertyInsert, [
        this.name,
        name,
        JSON.stringify(entries),
      ]);
    });
  }

  async loadNamespace(namespace: Namespace): Promise<Record<string, string>> {
    const name = namespaceName(namespace);
    const { rows } = await this.pool.query(
      'SELECT property_key, property_value FROM ' +
        'iceberg_namespace_properties WHERE ' +
        namespacePropertyKey,
      [this.name, name],
    );
    if (!rows.length) {
      await this.requireNamespace(this.pool, name);
    }
    return {
      location: metastoreLocation(this.warehouse, ...namespace),
      ...Object.fromEntries(
        rows
          .filter((row) => row.property_key !== 'exists')
          .map((row) => [
            string(row.property_key, 'property key'),
            string(row.property_value, 'property value'),
          ]),
      ),
    };
  }

  async updateNamespaceProperties(
    namespace: Namespace,
    change: NamespacePropertyUpdate,
  ): Promise<NamespacePropertyResult> {
    const name = namespaceName(namespace);
    const updates = propertyUpdates(change.updates ?? {});
    const removedKeys = new Set(change.removals);
    if (removedKeys.has('exists')) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Cannot remove the PostgreSQL namespace existence property',
      );
    }
    if (updates.some(([key]) => removedKeys.has(key))) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'A namespace property cannot be updated and removed together',
      );
    }
    return this.changeNamespace(async (client) => {
      await this.requireNamespace(client, name);
      const removals = [...removedKeys];
      const removed = new Set<unknown>();
      if (removals.length) {
        const { rows } = await client.query(
          'DELETE FROM iceberg_namespace_properties WHERE ' +
            namespacePropertyKey +
            ' AND property_key = ANY($3::text[]) RETURNING property_key',
          [this.name, name, removals],
        );
        for (const row of rows) {
          removed.add(row.property_key);
        }
      }
      if (updates.length) {
        await client.query(
          namespacePropertyInsert +
            (' ON CONFLICT (catalog_name, namespace, property_key) DO ' +
              'UPDATE SET property_value = excluded.property_value'),
          [this.name, name, JSON.stringify(Object.fromEntries(updates))],
        );
      }
      return {
        updated: updates.map(([key]) => key),
        removed: removals.filter((key) => removed.has(key)),
        missing: removals.filter((key) => !removed.has(key)),
      };
    });
  }

  async dropNamespace(namespace: Namespace): Promise<boolean> {
    const name = namespaceName(namespace);
    if (!name) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot drop the PostgreSQL root namespace',
      );
    }
    return this.changeNamespace(async (client) => {
      const names = await this.namespaces(client, name);
      const { rows } = await client.query(
        'SELECT 1 FROM iceberg_tables WHERE catalog_name = $1 AND ' +
          'table_namespace = $2 LIMIT 1',
        [this.name, name],
      );
      const functions =
        (await this.hasFunctionRelation(client)) &&
        (
          await client.query(
            `SELECT 1 FROM ${functionRelation
              } WHERE catalog_name = $1 AND table_namespace = $2 LIMIT 1`,
            [this.name, name],
          )
        ).rows.length > 0;
      if (names.some((child) => child !== name) || rows.length || functions) {
        throw new IcebergError(
          'NAMESPACE_NOT_EMPTY',
          'PostgreSQL namespace is not empty ' + name,
        );
      }
      const { rowCount } = await client.query(
        'DELETE FROM iceberg_namespace_properties WHERE ' +
          namespacePropertyKey,
        [this.name, name],
      );
      return !!rowCount;
    });
  }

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

  async listTables(
    namespace: Namespace,
    { signal }: ListTablesOptions = {},
  ): Promise<TableIdentifier[]> {
    signal?.throwIfAborted();
    return awaitWithSignal(this.listObjects(namespace, 'table'), signal);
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

  async listViews(namespace: Namespace): Promise<TableIdentifier[]> {
    await this.requireViewSupport();
    return this.listObjects(namespace, 'view');
  }

  listFunctions(namespace: Namespace): Promise<TableIdentifier[]> {
    return this.listObjects(namespace, 'function');
  }
}
