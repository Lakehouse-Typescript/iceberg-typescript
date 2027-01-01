import {
  catalogError,
} from '../../../errors.js';
import { awaitWithSignal } from '../../../../runtime/abort.js';
import { string } from '../../../../metadata/index.js';
import type {
  CatalogListOptions,
  CatalogNamespaceLocation,
  CatalogOperationOptions,
  Namespace,
  NamespacePropertyResult,
  NamespacePropertyUpdate,
  TableIdentifier,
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
  namespaceLocationPropertiesFromRows,
} from '../../locations/namespace-locations.js';
import { postgresqlNamespacesPage } from './page.js';
import { listPostgreSQLNamespaceLocations } from './locations.js';
import {
  changePostgreSQLNamespace,
} from './locks.js';
import type { PostgreSQLNamespaceChangeOptions } from './locks.js';
import { PostgreSQLFunctionRelation } from './function-relation.js';
import { listPostgreSQLNamespaces } from './list.js';
import { postgresCatalogObjectFilter } from './object-filter.js';
import { removePostgreSQLNamespaceGrants } from
  '../authorization/authorization.js';
import { currentCatalogChangeEventContext } from '../../events/context.js';
import {
  validatedNamespacePropertyRemovals,
} from '../../catalog/namespace-properties.js';
import {
  namespaceChildSources,
  namespaceObjectSources,
  namespacePresenceSql,
} from './presence.js';
import {
  namespacePropertyKey,
  namespacePropertyInsert,
  hasRecordType,
  objectKey,
  namespaceName,
  namespaceDescendantPattern,
  propertyUpdates,
  transaction,
} from '../database.js';
import type {
  PostgreSQLQueries,
  PostgreSQLClient,
  PostgreSQLPool,
  TableKey,
  CatalogObjectKind,
} from '../database.js';
import type { CatalogPageRequest } from '../../pagination/page-token.js';

export class PostgreSQLCatalogNamespaces {
  private readonly functionRelations: PostgreSQLFunctionRelation;

  protected constructor(
    protected readonly pool: PostgreSQLPool,
    readonly name: string,
    readonly warehouse: string,
    protected readonly strictNamespaces: boolean,
    protected typedRecords: boolean,
    protected readonly storage?: WritableFileIO,
  ) {
    this.functionRelations = new PostgreSQLFunctionRelation(pool);
  }

  protected get io(): WritableFileIO {
    return this.storage ?? localFileIO;
  }

  protected objectFilter(kind: CatalogObjectKind): string {
    return postgresCatalogObjectFilter(kind, this.typedRecords);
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
    options: PostgreSQLNamespaceChangeOptions = {},
  ): Promise<T> {
    return changePostgreSQLNamespace(
      this.pool,
      this.name,
      namespaceNames,
      work,
      options,
    );
  }

  protected async hasFunctionRelation(db: PostgreSQLQueries): Promise<boolean> {
    return this.functionRelations.has(db);
  }

  protected markFunctionRelationAvailable(): void {
    this.functionRelations.markAvailable();
  }

  private async namespaces(db: PostgreSQLQueries, parent: string,
    first = false, limit?: number): Promise<string[]> {
    const functions = await this.hasFunctionRelation(db);
    return listPostgreSQLNamespaces(
      db, this.name, parent, functions, first, limit,
    );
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
    { signal, limit, overlapLocation }: {
      signal?: AbortSignal;
      limit?: number;
      overlapLocation?: string;
    } = {},
  ): Promise<CatalogNamespaceLocation[]> {
    return listPostgreSQLNamespaceLocations({
      pool: this.pool,
      name: this.name,
      warehouse: this.warehouse,
      storageConfigured: this.storage !== undefined,
      hasFunctionRelation: () => this.hasFunctionRelation(this.pool),
      listNamespaces: (itemLimit) =>
        this.namespaces(this.pool, '', false, itemLimit),
    }, { signal, limit, overlapLocation });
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
    return namespaceLocationPropertiesFromRows(rows);
  }

  async listNamespaces(
    parent: Namespace = [],
    options: CatalogListOptions = {},
  ): Promise<Namespace[]> {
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
    { signal }: CatalogOperationOptions = {},
  ): Promise<void> {
    signal?.throwIfAborted();
    const name = namespaceName(namespace);
    const inlineRootLock = !name.includes('.');
    const functions = await this.hasFunctionRelation(this.pool);
    const entries = Object.fromEntries([
      ['exists', 'true'],
      ...propertyUpdates(properties),
    ]);
    const eventContext = currentCatalogChangeEventContext();
    await this.changeNamespace([name], async (client) => {
      const namespacePresence = namespacePresenceSql(name, functions);
      const eventContextCte = eventContext
        ? 'event_context AS MATERIALIZED (SELECT ' +
          "set_config('iceberg.catalog_change_principal_id', $5, true), " +
          "set_config('iceberg.catalog_change_request_id', $6, true), " +
          "set_config('iceberg.catalog_change_request_method', $7, true), " +
          "set_config('iceberg.catalog_change_request_path', $8, true)), "
        : '';
      const eventContextJoin = eventContext
        ? ' CROSS JOIN event_context'
        : '';
      let presenceCte: string;
      if (inlineRootLock) {
        presenceCte = 'namespace_lock AS MATERIALIZED (' +
          'SELECT pg_advisory_xact_lock(' +
          "hashtext('Iceberg JDBC namespace changes'), " +
          "hashtext(current_schema() || '.' || $1 || '.' || $2))), " +
          'namespace_presence AS (SELECT presence.found FROM (' +
          namespacePresence +
          ') AS presence CROSS JOIN namespace_lock' + eventContextJoin + '), '
      } else if (eventContext) {
        presenceCte = 'namespace_presence AS (SELECT presence.found FROM (' +
          namespacePresence + ') AS presence CROSS JOIN event_context), '
      } else {
        presenceCte = 'namespace_presence AS (' + namespacePresence + '), ';
      }
      const { rows } = await client.query(
        'WITH ' + eventContextCte + presenceCte +
          'inserted AS (' +
          'INSERT INTO iceberg_namespace_properties ' +
            '(catalog_name, namespace, property_key, property_value) ' +
            'SELECT $1, $2, key, value FROM jsonb_each_text($4::jsonb) ' +
            'CROSS JOIN namespace_presence ' +
            'WHERE NOT namespace_presence.found ' +
            'RETURNING 1) ' +
          'SELECT namespace_presence.found AS namespace_exists, ' +
          'EXISTS (SELECT 1 FROM inserted) AS inserted ' +
          'FROM namespace_presence',
        [
          this.name,
          name,
          namespaceDescendantPattern(name + '.'),
          JSON.stringify(entries),
          ...(eventContext ? [
            eventContext.principal.id,
            eventContext.request.id,
            eventContext.request.method,
            eventContext.request.path,
          ] : []),
        ],
      );
      if (rows[0]?.namespace_exists === true) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS',
          'PostgreSQL namespace already exists ' + name,
        );
      }
      signal?.throwIfAborted();
    }, {
      ...(signal && { signal }),
      hierarchical: true,
      ...(inlineRootLock && { rootLockInWork: true }),
      eventContextInWork: true,
    });
  }

  async createNamespaceWithResponseProperties(
    namespace: Namespace,
    properties: Readonly<Record<string, string>> = {},
    options: { signal?: AbortSignal } = {},
  ): Promise<Record<string, string>> {
    await this.createNamespace(namespace, properties, options);
    return {
      location: metastoreLocation(this.warehouse, ...namespace),
      ...properties,
    };
  }

  async loadNamespace(
    namespace: Namespace,
    { signal }: CatalogOperationOptions = {},
  ): Promise<Record<string, string>> {
    signal?.throwIfAborted();
    const name = namespaceName(namespace);
    const { rows } = await awaitWithSignal(this.pool.query(
      'SELECT property_key, property_value FROM ' +
        'iceberg_namespace_properties WHERE ' +
        namespacePropertyKey,
      [this.name, name],
    ), signal);
    if (!rows.length) {
      await awaitWithSignal(this.requireNamespace(this.pool, name), signal);
    }
    signal?.throwIfAborted();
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
    { signal }: CatalogOperationOptions = {},
  ): Promise<NamespacePropertyResult> {
    signal?.throwIfAborted();
    const name = namespaceName(namespace);
    const updates = propertyUpdates(change.updates ?? {});
    const removals = validatedNamespacePropertyRemovals(
      updates, change.removals, 'PostgreSQL',
    );
    return this.changeNamespace([name], async (client) => {
      signal?.throwIfAborted();
      if (removals.length === 0) {
        const functions = await this.hasFunctionRelation(client);
        const { rows } = await client.query(
          'WITH namespace_presence AS (' +
            namespacePresenceSql(name, functions) +
            '), updated AS (' +
            'INSERT INTO iceberg_namespace_properties ' +
              '(catalog_name, namespace, property_key, property_value) ' +
              'SELECT $1, $2, key, value FROM jsonb_each_text($4::jsonb) ' +
              'CROSS JOIN namespace_presence ' +
              'WHERE namespace_presence.found ' +
              'ON CONFLICT (catalog_name, namespace, property_key) DO ' +
              'UPDATE SET property_value = excluded.property_value ' +
              'RETURNING property_key) ' +
            'SELECT namespace_presence.found AS namespace_exists, ' +
            'EXISTS (SELECT 1 FROM updated) AS updated ' +
            'FROM namespace_presence',
          [
            this.name,
            name,
            namespaceDescendantPattern(name + '.'),
            JSON.stringify(Object.fromEntries(updates)),
          ],
        );
        if (rows[0]?.namespace_exists !== true) {
          throw catalogError(
            'CATALOG_NOT_FOUND',
            'No such PostgreSQL namespace ' + name,
          );
        }
        return {
          updated: updates.map(([key]) => key),
          removed: [],
          missing: [],
        };
      }
      await this.requireNamespace(client, name);
      signal?.throwIfAborted();
      const { rows } = await client.query(
        'DELETE FROM iceberg_namespace_properties WHERE ' +
          namespacePropertyKey +
          ' AND property_key = ANY($3::text[]) RETURNING property_key',
        [this.name, name, removals],
      );
      const removed = new Set(rows.map((row) => row.property_key));
      // Other clients may store only user properties for a namespace.
      if (removed.size) {
        signal?.throwIfAborted();
        await client.query(
          namespacePropertyInsert +
            ' ON CONFLICT (catalog_name, namespace, property_key) DO NOTHING',
          [this.name, name, JSON.stringify({ exists: 'true' })],
        );
      }
      if (updates.length) {
        signal?.throwIfAborted();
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
    }, {
      ...(signal && { signal }),
      lockMode: 'shared',
      hierarchical: true,
    });
  }

  async dropNamespace(
    namespace: Namespace,
    {
      signal,
      removeResourceGrants,
    }: CatalogOperationOptions = {},
  ): Promise<boolean> {
    signal?.throwIfAborted();
    const name = namespaceName(namespace);
    if (!name) {
      throw catalogError(
        'INVALID_OPERATION',
        'Cannot drop the PostgreSQL root namespace',
      );
    }
    return this.changeNamespace([name], async (client) => {
      signal?.throwIfAborted();
      const functions = await this.hasFunctionRelation(client);
      const { rows } = await client.query(
        'WITH namespace_presence AS (' +
          namespacePresenceSql(name, functions) +
          '), checks AS (' +
          'SELECT namespace_presence.found AS namespace_exists, ' +
            'EXISTS (SELECT 1 FROM (' +
              namespaceChildSources(functions) +
            ') AS children) AS has_children, ' +
            'EXISTS (SELECT 1 FROM (' +
              namespaceObjectSources(functions) +
            ') AS objects) AS has_objects ' +
          'FROM namespace_presence), deleted AS (' +
          'DELETE FROM iceberg_namespace_properties AS properties ' +
          'USING checks WHERE properties.catalog_name = $1 ' +
            'AND properties.namespace = $2 AND checks.namespace_exists ' +
            'AND NOT checks.has_children AND NOT checks.has_objects ' +
          'RETURNING 1) ' +
          'SELECT checks.namespace_exists, checks.has_children, ' +
            'checks.has_objects, EXISTS (SELECT 1 FROM deleted) AS dropped ' +
          'FROM checks',
        [this.name, name, namespaceDescendantPattern(name + '.')],
      );
      const outcome = rows[0];
      if (outcome?.has_children || outcome?.has_objects) {
        throw catalogError(
          'NAMESPACE_NOT_EMPTY',
          'PostgreSQL namespace is not empty ' + name,
        );
      }
      const dropped = outcome?.dropped === true;
      if (dropped && removeResourceGrants) {
        await removePostgreSQLNamespaceGrants(client, this.name, namespace);
      }
      return dropped;
    }, { ...(signal && { signal }), hierarchical: true });
  }
}

