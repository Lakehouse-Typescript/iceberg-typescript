import { catalogError } from '../../../errors.js';
import type {
  IcebergRestAuthorizationCheck,
  IcebergRestGrant,
  IcebergRestAuthorizationGrantChanges,
  IcebergRestAuthorizationGrantPage,
  IcebergRestAuthorizationGrantPageQuery,
  IcebergRestGrantManagementStore,
  IcebergRestCatalogRole,
  IcebergRestCatalogRoleStore,
} from '../../../server/types.js';
import {
  authorizationGrantPage,
  decodeGrantPageCursor,
  grantPageScope,
  normalizeGrantChanges,
  normalizeGrantPageQuery,
} from '../../../server/grants.js';
import {
  authorizationCheckKeys,
  authorizationResourceKey,
  authorizationSubjectKey,
  decodeAuthorizationResourceKey,
  decodeAuthorizationSubjectKey,
  validateIcebergRestGrant,
} from '../../../server/authorization.js';
import { transaction } from '../database.js';
import type { PostgreSQLPool } from '../database.js';
import {
  initializePostgreSQLCatalogRoles,
  PostgreSQLCatalogRoleStore,
} from './catalog-roles.js';

const grantsTable = 'iceberg_catalog_authorization_grants';

export class PostgreSQLRestAuthorizationStore
  implements IcebergRestGrantManagementStore, IcebergRestCatalogRoleStore
{
  private constructor(
    private readonly pool: PostgreSQLPool,
    private readonly catalogRoleStore: PostgreSQLCatalogRoleStore,
  ) {}

  static async open(
    pool: PostgreSQLPool,
  ): Promise<PostgreSQLRestAuthorizationStore> {
    await transaction(pool, async (client) => {
      await client.query(
        "SELECT pg_advisory_xact_lock(hashtext('Iceberg catalog authz'), " +
          'hashtext(current_schema()))',
      );
      await client.query(
        `CREATE TABLE IF NOT EXISTS ${grantsTable} (` +
          'catalog_id TEXT NOT NULL, subject_key TEXT NOT NULL, ' +
          'resource_key TEXT NOT NULL, action TEXT NOT NULL, ' +
          'PRIMARY KEY (catalog_id, subject_key, action, resource_key))',
      );
      await client.query(
        `CREATE INDEX IF NOT EXISTS ${grantsTable}_resource ` +
          `ON ${grantsTable} ` +
          '(catalog_id, resource_key, subject_key, action)',
      );
      await initializePostgreSQLCatalogRoles(client);
    });
    return new PostgreSQLRestAuthorizationStore(
      pool,
      new PostgreSQLCatalogRoleStore(pool, grantsTable),
    );
  }

  async grant(grant: IcebergRestGrant): Promise<void> {
    validateIcebergRestGrant(grant);
    const values = [
      grant.catalogId,
      authorizationSubjectKey(grant.subject),
      authorizationResourceKey(grant.resource),
      grant.action,
    ];
    if (grant.subject.type === 'catalog-role') {
      await transaction(this.pool, async (client) => {
        await this.catalogRoleStore.requireCatalogRole(
          client,
          grant.catalogId,
          grant.subject.id,
          'FOR KEY SHARE',
        );
        await client.query(
          `INSERT INTO ${grantsTable} ` +
            '(catalog_id, subject_key, resource_key, action) ' +
            'VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING',
          values,
        );
      });
    } else {
      await this.pool.query(
        `INSERT INTO ${grantsTable} ` +
          '(catalog_id, subject_key, resource_key, action) ' +
          'VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING',
        values,
      );
    }
  }

  async revoke(grant: IcebergRestGrant): Promise<boolean> {
    validateIcebergRestGrant(grant);
    const result = await this.pool.query(
      `DELETE FROM ${grantsTable} WHERE catalog_id = $1 AND ` +
        'subject_key = $2 AND resource_key = $3 AND action = $4',
      [
        grant.catalogId,
        authorizationSubjectKey(grant.subject),
        authorizationResourceKey(grant.resource),
        grant.action,
      ],
    );
    return (result.rowCount ?? 0) > 0;
  }

  async renameResourceGrants(
    catalogId: string,
    from: IcebergRestGrant['resource'],
    to: IcebergRestGrant['resource'],
  ): Promise<void> {
    validateAuthorizationCatalogId(catalogId);
    const fromKey = authorizationResourceKey(from);
    const toKey = authorizationResourceKey(to);
    if (fromKey === toKey) {
      return;
    }
    await this.pool.query(
      `WITH source_grants AS MATERIALIZED (` +
        `SELECT subject_key, action FROM ${grantsTable} ` +
        'WHERE catalog_id = $1 AND resource_key = $2), ' +
        `deleted_destination AS (DELETE FROM ${grantsTable} AS destination ` +
          'WHERE destination.catalog_id = $1 AND ' +
          'destination.resource_key = $3 AND NOT EXISTS (' +
          'SELECT 1 FROM source_grants AS source WHERE ' +
          'source.subject_key = destination.subject_key AND ' +
          'source.action = destination.action) RETURNING 1), ' +
        `inserted_destination AS (INSERT INTO ${grantsTable} ` +
          '(catalog_id, subject_key, resource_key, action) ' +
          'SELECT $1, source.subject_key, $3, source.action ' +
          'FROM source_grants AS source ON CONFLICT DO NOTHING ' +
          'RETURNING 1), ' +
        `deleted_source AS (DELETE FROM ${grantsTable} WHERE ` +
          'catalog_id = $1 AND resource_key = $2 RETURNING 1) ' +
        'SELECT (SELECT count(*) FROM deleted_destination) AS removed, ' +
        '(SELECT count(*) FROM inserted_destination) AS inserted, ' +
        '(SELECT count(*) FROM deleted_source) AS moved',
      [catalogId, fromKey, toKey],
    );
  }

  async removeResourceGrants(
    catalogId: string,
    resource: IcebergRestGrant['resource'],
  ): Promise<void> {
    validateAuthorizationCatalogId(catalogId);
    await this.pool.query(
      `DELETE FROM ${grantsTable} WHERE catalog_id = $1 AND ` +
        'resource_key = $2',
      [catalogId, authorizationResourceKey(resource)],
    );
  }

  async apply(changes: IcebergRestAuthorizationGrantChanges): Promise<void> {
    const normalized = normalizeGrantChanges(changes);
    await transaction(this.pool, async (client) => {
      await this.catalogRoleStore.requireCatalogRoleGrants(
        client,
        normalized.writes,
      );
      for (const grant of normalized.deletes) {
        await client.query(
          `DELETE FROM ${grantsTable} WHERE catalog_id = $1 AND ` +
            'subject_key = $2 AND resource_key = $3 AND action = $4',
          [
            grant.catalogId,
            authorizationSubjectKey(grant.subject),
            authorizationResourceKey(grant.resource),
            grant.action,
          ],
        );
      }
      for (const grant of normalized.writes) {
        await client.query(
          `INSERT INTO ${grantsTable} ` +
            '(catalog_id, subject_key, resource_key, action) ' +
            'VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING',
          [
            grant.catalogId,
            authorizationSubjectKey(grant.subject),
            authorizationResourceKey(grant.resource),
            grant.action,
          ],
        );
      }
    });
  }

  async list(catalogId: string): Promise<IcebergRestGrant[]> {
    if (!catalogId || !catalogId.trim()) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid authorization catalog',
      );
    }
    const { rows } = await this.pool.query(
      `SELECT subject_key, resource_key, action FROM ${grantsTable} ` +
        'WHERE catalog_id = $1 ORDER BY subject_key, resource_key, action',
      [catalogId],
    );
    return rows.map((row) => readGrantRow(row, catalogId));
  }

  async listResource(
    input: IcebergRestAuthorizationGrantPageQuery,
  ): Promise<IcebergRestAuthorizationGrantPage> {
    const query = normalizeGrantPageQuery(input);
    const scope = grantPageScope(query);
    const cursor = decodeGrantPageCursor(query.pageToken, scope);
    const values: unknown[] = [
      query.catalogId,
      authorizationResourceKey(query.resource),
    ];
    let cursorClause = '';
    if (cursor) {
      values.push(cursor.subjectKey, cursor.subjectKey, cursor.action);
      const subjectIndex = values.length - 2;
      cursorClause =
        ' AND (subject_key > $' + subjectIndex + ' OR ' +
        '(subject_key = $' + (subjectIndex + 1) + ' AND action > $' +
        (subjectIndex + 2) + '))';
    }
    values.push(query.pageSize + 1);
    const { rows } = await this.pool.query(
      `SELECT subject_key, resource_key, action FROM ${grantsTable} ` +
        'WHERE catalog_id = $1 AND resource_key = $2' + cursorClause +
        ' ORDER BY subject_key, action LIMIT $' + values.length,
      values,
    );
    const grants = rows.map((row) => readGrantRow(row, query.catalogId));
    const page = authorizationGrantPage(grants, query, scope);
    return { grants: page.values, nextPageToken: page.nextPageToken };
  }

  async isAllowed(check: IcebergRestAuthorizationCheck): Promise<boolean> {
    return this.isAllowedWithCatalogRoles(
      check,
      [],
    );
  }

  async isAllowedWithCatalogRoles(
    check: IcebergRestAuthorizationCheck,
    identityRoleIds: readonly string[],
  ): Promise<boolean> {
    return transaction(this.pool, async (client) => {
      const catalogRoleIds =
        await this.catalogRoleStore.resolveCatalogRoleIdsForAuthorization(
          client,
          check.catalogId,
          identityRoleIds,
        );
      const keys = authorizationCheckKeys({
        ...check,
        catalogRoleIds: [
          ...(check.catalogRoleIds ?? []),
          ...catalogRoleIds,
        ],
      });
      const { rows } = await client.query(
        `SELECT 1 FROM ${grantsTable} WHERE catalog_id = $1 AND ` +
          'subject_key = ANY($2::text[]) AND ' +
          'resource_key = ANY($3::text[]) AND action = ANY($4::text[]) ' +
          'LIMIT 1',
        [
          keys.catalogId,
          keys.subjectKeys,
          keys.resourceKeys,
          keys.actions,
        ],
      );
      return rows.length !== 0;
    });
  }

  async createCatalogRole(input: {
    catalogId: string;
    id: string;
    properties?: Readonly<Record<string, string>>;
  }): Promise<IcebergRestCatalogRole> {
    return this.catalogRoleStore.createCatalogRole(input);
  }

  async listCatalogRoles(catalogId: string): Promise<IcebergRestCatalogRole[]> {
    return this.catalogRoleStore.listCatalogRoles(catalogId);
  }

  async getCatalogRole(
    catalogId: string,
    roleId: string,
  ): Promise<IcebergRestCatalogRole | undefined> {
    return this.catalogRoleStore.getCatalogRole(catalogId, roleId);
  }

  async updateCatalogRole(input: {
    catalogId: string;
    id: string;
    currentVersion: number;
    properties: Readonly<Record<string, string>>;
  }): Promise<IcebergRestCatalogRole> {
    return this.catalogRoleStore.updateCatalogRole(input);
  }

  async deleteCatalogRole(catalogId: string, roleId: string): Promise<boolean> {
    return this.catalogRoleStore.deleteCatalogRole(catalogId, roleId);
  }

  async bindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<void> {
    return this.catalogRoleStore.bindIdentityRole(
      catalogId, roleId, identityRoleId,
    );
  }

  async unbindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<boolean> {
    return this.catalogRoleStore.unbindIdentityRole(
      catalogId, roleId, identityRoleId,
    );
  }

  async listIdentityRoles(
    catalogId: string,
    roleId: string,
  ): Promise<string[]> {
    return this.catalogRoleStore.listIdentityRoles(catalogId, roleId);
  }

  async resolveCatalogRoleIds(
    catalogId: string,
    identityRoleIds: readonly string[],
  ): Promise<string[]> {
    return this.catalogRoleStore.resolveCatalogRoleIds(
      catalogId, identityRoleIds,
    );
  }

}

function readGrantRow(
  row: Record<string, unknown>,
  catalogId: string,
): IcebergRestGrant {
  if (
    typeof row.subject_key !== 'string' ||
    typeof row.resource_key !== 'string' || typeof row.action !== 'string'
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored catalog authorization grant',
    );
  }
  return {
    catalogId,
    subject: decodeAuthorizationSubjectKey(row.subject_key),
    resource: decodeAuthorizationResourceKey(row.resource_key),
    action: row.action,
  };
}

function validateAuthorizationCatalogId(catalogId: string): void {
  if (typeof catalogId !== 'string' || !catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid authorization catalog');
  }
}

