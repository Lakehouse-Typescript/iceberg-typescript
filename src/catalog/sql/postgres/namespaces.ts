import { catalogLocalCommitUnknownError, catalogError } from '../../errors.js';
import { awaitWithSignal } from '../../../runtime/abort.js';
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
import { postgresqlNamespacesPage } from './namespaces-page.js';
import {
  namespacePropertyKey,
  namespacePropertyInsert,
  hasRecordType,
  objectRelation,
  objectKey,
  namespaceName,
  namespaceDescendantPattern,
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
import {
  catalogPage,
  decodeCatalogPageToken,
} from '../page-token.js';
import type { CatalogPageRequest } from '../page-token.js';

export class PostgreSQLCatalogNamespaces {
  private functionRelationCache:
    { available: boolean; expiresAt: number } | undefined;
  private functionRelationLookup: Promise<boolean> | undefined;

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
      throw catalogError(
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
    namespaceNames: readonly string[],
    work: (client: PostgreSQLClient) => Promise<T>,
    metadataLocation?: string,
    lockMode: 'shared' | 'exclusive' = 'exclusive',
  ): Promise<T> {
    const roots = [...new Set(namespaceNames.map(
      (name) => name.split('.')[0] ?? '',
    ))].sort();
    const lockFunction = lockMode === 'shared'
      ? 'pg_advisory_xact_lock_shared'
      : 'pg_advisory_xact_lock';
    return transaction(
      this.pool,
      async (client) => {
        for (const root of roots) {
          await client.query(
            `SELECT ${lockFunction}(hashtext('Iceberg JDBC namespace ` +
              "changes'), hashtext(current_schema() || '.' || $1 || '.' || $2))",
            [this.name, root],
          );
        }
        return work(client);
      },
      metadataLocation === undefined
        ? undefined
        : (cause) => catalogLocalCommitUnknownError(metadataLocation, cause),
    );
  }

  protected async hasFunctionRelation(db: PostgreSQLQueries): Promise<boolean> {
    if (db !== this.pool) {
      return await this.queryFunctionRelation(db);
    }
    const now = Date.now();
    const cached = this.functionRelationCache;
    if (cached && cached.expiresAt > now) {
      return cached.available;
    }
    const lookup = this.functionRelationLookup ?? this.queryFunctionRelation(db);
    this.functionRelationLookup = lookup;
    try {
      const available = await lookup;
      this.functionRelationCache = {
        available,
        expiresAt: Date.now() + 100,
      };
      return available;
    } finally {
      if (this.functionRelationLookup === lookup) {
        this.functionRelationLookup = undefined;
      }
    }
  }

  protected markFunctionRelationAvailable(): void {
    this.functionRelationCache = {
      available: true,
      expiresAt: Date.now() + 100,
    };
    this.functionRelationLookup = undefined;
  }

  private async queryFunctionRelation(
    db: PostgreSQLQueries,
  ): Promise<boolean> {
    return (await db.query('SELECT to_regclass($1) IS NOT NULL AS ready', [
      functionRelation,
    ])).rows[0]?.ready === true;
  }

  private async namespaces(
    db: PostgreSQLQueries,
    parent: string,
    first = false,
    limit?: number,
  ): Promise<string[]> {
    const functions = await this.hasFunctionRelation(db);
    const condition = (column: string) =>
      `${column} = $2 OR ${column} LIKE $3 ESCAPE '!'`;
    const prefix = parent ? parent + '.' : '';
    const pattern = namespaceDescendantPattern(prefix);
    const { rows } = await db.query(
      'SELECT table_namespace AS name FROM iceberg_tables WHERE ' +
        'catalog_name = $1 ' +
        `AND (${condition('table_namespace')}) ` +
        (first ? 'UNION ALL ' : 'UNION ') +
        'SELECT table_namespace AS name FROM ' +
        'iceberg_catalog_deleted_tabulars WHERE catalog_name = $1 ' +
        `AND (${condition('table_namespace')}) ` +
        (first ? 'UNION ALL ' : 'UNION ') +
        ('SELECT namespace AS name FROM iceberg_namespace_properties ' +
          'WHERE catalog_name = $1 ') +
        `AND (${condition('namespace')}) ` +
        (functions
          ? (first ? 'UNION ALL ' : 'UNION ') +
            `SELECT table_namespace AS name FROM ${functionRelation
              } WHERE catalog_name = $1 ` +
            `AND (${condition('table_namespace')})`
          : '') +
        (first
          ? ' LIMIT 1'
          : ' ORDER BY name' + (limit === undefined ? '' : ' LIMIT $4')),
      [this.name, parent, pattern,
        ...(first || limit === undefined ? [] : [limit])],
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
      throw catalogError(
        'CATALOG_NOT_FOUND',
        'No such PostgreSQL namespace ' + name,
      );
    }
  }

  namespaceExists(namespace: Namespace): Promise<boolean> {
    return this.hasNamespace(this.pool, namespaceName(namespace));
  }

  async listNamespaceLocations(
    { signal, limit }: { signal?: AbortSignal; limit?: number } = {},
  ): Promise<CatalogNamespaceLocation[]> {
    signal?.throwIfAborted();
    const names = await awaitWithSignal(
      this.namespaces(this.pool, '', false, limit),
      signal,
    );
    if (!names.length) {
      return [];
    }
    const { rows } = await awaitWithSignal(this.pool.query(
      'SELECT namespace, property_value FROM ' +
        'iceberg_namespace_properties WHERE catalog_name = $1 ' +
        "AND property_key = 'location'",
      [this.name],
    ), signal);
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
    return Array.from(namespaces, ([key, namespace]) => ({
      namespace,
      location: locations.get(key) ?? metastoreLocation(
        this.warehouse,
        ...namespace,
      ),
    }));
  }

  async listNamespaceLocationProperties(
    { signal, limit }: { signal?: AbortSignal; limit?: number } = {},
  ): Promise<CatalogNamespaceLocation[]> {
    signal?.throwIfAborted();
    const { rows } = await awaitWithSignal(this.pool.query(
      'SELECT namespace, property_value FROM ' +
        'iceberg_namespace_properties WHERE catalog_name = $1 ' +
        "AND property_key = 'location' ORDER BY namespace" +
        (limit === undefined ? '' : ' LIMIT $2'),
      [this.name, ...(limit === undefined ? [] : [limit])],
    ), signal);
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
    return listCatalogItems(
      options,
      async () => {
        const names = await this.namespaces(this.pool, name);
      if (name && !names.length) {
        throw catalogError(
          'CATALOG_NOT_FOUND',
          'No such PostgreSQL namespace ' + name,
        );
      }
        return immediateNamespaceChildren(parent, name, names);
      },
      (request) => this.listNamespacesPage(parent, request),
    );
  }

  async listNamespacesPage(
    parent: Namespace,
    options: CatalogPageRequest,
  ) {
    return postgresqlNamespacesPage(
      this.pool,
      this.name,
      parent,
      options,
      () => this.hasFunctionRelation(this.pool),
      (name) => this.requireNamespace(this.pool, name),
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
    const name = namespaceName(namespace);
    const entries = Object.fromEntries([
      ['exists', 'true'],
      ...propertyUpdates(properties),
    ]);
    await this.changeNamespace([name], async (client) => {
      if (await this.hasNamespace(client, name)) {
        throw catalogError(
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

  protected async namespacePropertiesForTable(
    namespace: Namespace,
  ): Promise<Record<string, string>> {
    if (
      !this.strictNamespaces &&
      !(await this.namespaceExists(namespace))
    ) {
      return {};
    }
    return await this.loadNamespace(namespace);
  }

  async updateNamespaceProperties(
    namespace: Namespace,
    change: NamespacePropertyUpdate,
  ): Promise<NamespacePropertyResult> {
    const name = namespaceName(namespace);
    const updates = propertyUpdates(change.updates ?? {});
    const removedKeys = new Set(change.removals);
    if (removedKeys.has('exists')) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Cannot remove the PostgreSQL namespace existence property',
      );
    }
    if (updates.some(([key]) => removedKeys.has(key))) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'A namespace property cannot be updated and removed together',
      );
    }
    return this.changeNamespace([name], async (client) => {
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
      throw catalogError(
        'INVALID_OPERATION',
        'Cannot drop the PostgreSQL root namespace',
      );
    }
    return this.changeNamespace([name], async (client) => {
      const names = await this.namespaces(client, name);
      const { rows } = await client.query(
        'SELECT 1 FROM iceberg_tables WHERE catalog_name = $1 AND ' +
          'table_namespace = $2 UNION ALL ' +
          'SELECT 1 FROM iceberg_catalog_deleted_tabulars WHERE ' +
          'catalog_name = $1 AND table_namespace = $2 LIMIT 1',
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
        throw catalogError(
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

