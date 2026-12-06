import { catalogError } from '../../../errors.js';
import {
  normalizeCatalogRoleProperties,
  normalizeCatalogRoleReference,
  normalizeCatalogRoleVersion,
  normalizeIdentityRoleId,
  prepareCatalogRoleUpdate,
} from '../../../server/catalog-roles.js';
import { validateNonEmptyCatalogId } from '../../../server/validation.js';
import { authorizationSubjectKey } from '../../../server/authorization.js';
import type {
  IcebergRestCatalogRole,
  IcebergRestCatalogRoleStore,
  IcebergRestGrant,
} from '../../../server/types.js';
import { isPostgreSQLUniqueConflict, transaction } from '../database.js';
import type { PostgreSQLClient, PostgreSQLPool } from '../database.js';
import {
  catalogRoleSchemaStatements,
  catalogRolesTable,
  identityRoleBindingsTable,
} from '../../authorization/schema.js';

export {
  catalogRolesTable,
  identityRoleBindingsTable,
} from '../../authorization/schema.js';

export async function initializePostgreSQLCatalogRoles(
  client: PostgreSQLClient,
): Promise<void> {
  const [catalogRoleSchema, identityRoleBindingsSchema, identityIndexSchema] =
    catalogRoleSchemaStatements('BIGINT');
  await client.query(catalogRoleSchema);
  await client.query(
    `ALTER TABLE ${catalogRolesTable} ` +
      "ADD COLUMN IF NOT EXISTS properties_json TEXT NOT NULL DEFAULT '{}'",
  );
  await client.query(
    `ALTER TABLE ${catalogRolesTable} ` +
      'ADD COLUMN IF NOT EXISTS entity_version BIGINT NOT NULL DEFAULT 1',
  );
  await client.query(
    `ALTER TABLE ${catalogRolesTable} ` +
      'ADD COLUMN IF NOT EXISTS updated_at_ms BIGINT NOT NULL DEFAULT 0',
  );
  await client.query(
    `UPDATE ${catalogRolesTable} SET updated_at_ms = created_at_ms ` +
      'WHERE updated_at_ms = 0',
  );
  await client.query(identityRoleBindingsSchema);
  await client.query(identityIndexSchema);
}

export class PostgreSQLCatalogRoleStore
  implements IcebergRestCatalogRoleStore
{
  constructor(
    private readonly pool: PostgreSQLPool,
    private readonly grantsTable: string,
  ) {}

  async createCatalogRole(input: {
    catalogId: string;
    id: string;
    properties?: Readonly<Record<string, string>>;
  }): Promise<IcebergRestCatalogRole> {
    const reference = normalizeCatalogRoleReference(input.catalogId, input.id);
    const properties = normalizeCatalogRoleProperties(input.properties ?? {});
    const createdAt = Date.now();
    try {
      const { rows } = await this.pool.query(
        `INSERT INTO ${catalogRolesTable} ` +
          '(catalog_id, role_id, created_at_ms, properties_json, ' +
          'entity_version, updated_at_ms) ' +
          'VALUES ($1, $2, $3, $4, 1, $3) ' +
          'RETURNING catalog_id, role_id, created_at_ms, properties_json, ' +
          'entity_version, updated_at_ms',
        [
          reference.catalogId,
          reference.roleId,
          createdAt,
          JSON.stringify(properties),
        ],
      );
      if (!rows[0]) {
        throw catalogError(
          'INTERNAL_ERROR', 'Catalog role creation returned no role',
        );
      }
      return readCatalogRoleRow(rows[0]);
    } catch (error) {
      if (isPostgreSQLUniqueConflict(error)) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS', 'Catalog role already exists',
          { cause: error },
        );
      }
      throw error;
    }
  }

  async listCatalogRoles(catalogId: string): Promise<IcebergRestCatalogRole[]> {
    validateNonEmptyCatalogId(catalogId, 'Invalid role catalog ID');
    const { rows } = await this.pool.query(
      `SELECT catalog_id, role_id, created_at_ms, properties_json, ` +
        `entity_version, updated_at_ms FROM ${catalogRolesTable} ` +
        'WHERE catalog_id = $1 ORDER BY role_id',
      [catalogId],
    );
    return rows.map(readCatalogRoleRow);
  }

  async getCatalogRole(
    catalogId: string,
    roleId: string,
  ): Promise<IcebergRestCatalogRole | undefined> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    const { rows } = await this.pool.query(
      `SELECT catalog_id, role_id, created_at_ms, properties_json, ` +
        `entity_version, updated_at_ms FROM ${catalogRolesTable} ` +
        'WHERE catalog_id = $1 AND role_id = $2',
      [reference.catalogId, reference.roleId],
    );
    return rows[0] ? readCatalogRoleRow(rows[0]) : undefined;
  }

  async updateCatalogRole(input: {
    catalogId: string;
    id: string;
    currentVersion: number;
    properties: Readonly<Record<string, string>>;
  }): Promise<IcebergRestCatalogRole> {
    const update = prepareCatalogRoleUpdate(input);
    const { rows } = await this.pool.query(
      `UPDATE ${catalogRolesTable} SET properties_json = $1, ` +
        'entity_version = entity_version + 1, updated_at_ms = $2 ' +
        'WHERE catalog_id = $3 AND role_id = $4 AND entity_version = $5 ' +
        'RETURNING catalog_id, role_id, created_at_ms, properties_json, ' +
        'entity_version, updated_at_ms',
      [
        JSON.stringify(update.properties),
        update.updatedAt,
        update.reference.catalogId,
        update.reference.roleId,
        update.currentVersion,
      ],
    );
    if (rows[0]) {
      return readCatalogRoleRow(rows[0]);
    }
    if (!(await this.getCatalogRole(
      update.reference.catalogId,
      update.reference.roleId,
    ))) {
      throw catalogError('CATALOG_NOT_FOUND', 'Catalog role not found');
    }
    throw catalogError('COMMIT_CONFLICT', 'Catalog role version changed');
  }

  async deleteCatalogRole(catalogId: string, roleId: string): Promise<boolean> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    return transaction(this.pool, async (client) => {
      const { rows } = await client.query(
        `SELECT role_id FROM ${catalogRolesTable} ` +
          'WHERE catalog_id = $1 AND role_id = $2 FOR UPDATE',
        [reference.catalogId, reference.roleId],
      );
      if (!rows[0]) {
        return false;
      }
      await client.query(
        `DELETE FROM ${this.grantsTable} ` +
          'WHERE catalog_id = $1 AND subject_key = $2',
        [
          reference.catalogId,
          authorizationSubjectKey({
            type: 'catalog-role',
            id: reference.roleId,
          }),
        ],
      );
      const result = await client.query(
        `DELETE FROM ${catalogRolesTable} ` +
          'WHERE catalog_id = $1 AND role_id = $2',
        [reference.catalogId, reference.roleId],
      );
      return (result.rowCount ?? 0) > 0;
    });
  }

  async bindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<void> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    const identityId = normalizeIdentityRoleId(identityRoleId);
    await transaction(this.pool, async (client) => {
      await requireCatalogRole(
        client, reference.catalogId, reference.roleId, 'FOR KEY SHARE',
      );
      await client.query(
        `INSERT INTO ${identityRoleBindingsTable} ` +
          '(catalog_id, role_id, identity_role_id) VALUES ($1, $2, $3) ' +
          'ON CONFLICT DO NOTHING',
        [reference.catalogId, reference.roleId, identityId],
      );
    });
  }

  async unbindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<boolean> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    const identityId = normalizeIdentityRoleId(identityRoleId);
    return transaction(this.pool, async (client) => {
      await requireCatalogRole(
        client, reference.catalogId, reference.roleId, 'FOR KEY SHARE',
      );
      const result = await client.query(
        `DELETE FROM ${identityRoleBindingsTable} ` +
          'WHERE catalog_id = $1 AND role_id = $2 AND identity_role_id = $3',
        [reference.catalogId, reference.roleId, identityId],
      );
      return (result.rowCount ?? 0) > 0;
    });
  }

  async listIdentityRoles(
    catalogId: string,
    roleId: string,
  ): Promise<string[]> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    await requireCatalogRole(this.pool, reference.catalogId, reference.roleId);
    const { rows } = await this.pool.query(
      `SELECT identity_role_id FROM ${identityRoleBindingsTable} ` +
        'WHERE catalog_id = $1 AND role_id = $2 ORDER BY identity_role_id',
      [reference.catalogId, reference.roleId],
    );
    return rows.map((row) => {
      if (typeof row.identity_role_id !== 'string') {
        throw catalogError(
          'INTERNAL_ERROR', 'Invalid stored identity role binding',
        );
      }
      return row.identity_role_id;
    });
  }

  async resolveCatalogRoleIds(
    catalogId: string,
    identityRoleIds: readonly string[],
  ): Promise<string[]> {
    validateNonEmptyCatalogId(catalogId, 'Invalid role catalog ID');
    const identities = [...new Set(identityRoleIds.map(
      normalizeIdentityRoleId,
    ))];
    if (identities.length === 0) {
      return [];
    }
    const { rows } = await this.pool.query(
      `SELECT DISTINCT role_id FROM ${identityRoleBindingsTable} ` +
        'WHERE catalog_id = $1 AND identity_role_id = ANY($2::text[]) ' +
        'ORDER BY role_id',
      [catalogId, identities],
    );
    return rows.map((row) => {
      if (typeof row.role_id !== 'string') {
        throw catalogError('INTERNAL_ERROR', 'Invalid stored catalog role');
      }
      return row.role_id;
    });
  }

  async resolveCatalogRoleIdsForAuthorization(
    client: PostgreSQLClient,
    catalogId: string,
    identityRoleIds: readonly string[],
  ): Promise<string[]> {
    validateNonEmptyCatalogId(catalogId, 'Invalid role catalog ID');
    const identities = [...new Set(identityRoleIds.map(
      normalizeIdentityRoleId,
    ))];
    if (identities.length === 0) {
      return [];
    }
    const { rows } = await client.query(
      `SELECT role_id FROM ${identityRoleBindingsTable} ` +
        'WHERE catalog_id = $1 AND identity_role_id = ANY($2::text[]) ' +
        'FOR KEY SHARE',
      [catalogId, identities],
    );
    const roleIds = new Set<string>();
    for (const row of rows) {
      if (typeof row.role_id !== 'string') {
        throw catalogError('INTERNAL_ERROR', 'Invalid stored catalog role');
      }
      roleIds.add(row.role_id);
    }
    return [...roleIds].sort();
  }

  async requireCatalogRole(
    client: PostgreSQLClient,
    catalogId: string,
    roleId: string,
    lock = '',
  ): Promise<void> {
    return requireCatalogRole(client, catalogId, roleId, lock);
  }

  async requireCatalogRoleGrants(
    client: PostgreSQLClient,
    grants: readonly IcebergRestGrant[],
  ): Promise<void> {
    const roleIds = [...new Set(grants.flatMap((grant) =>
      grant.subject.type === 'catalog-role' ? [grant.subject.id] : []
    ))];
    if (roleIds.length === 0) {
      return;
    }
    const catalogId = grants[0]?.catalogId;
    if (catalogId === undefined) {
      throw catalogError('INVALID_ARGUMENT', 'Missing grant catalog ID');
    }
    const { rows } = await client.query(
      `SELECT role_id FROM ${catalogRolesTable} ` +
        'WHERE catalog_id = $1 AND role_id = ANY($2::text[]) FOR KEY SHARE',
      [catalogId, roleIds],
    );
    if (rows.length !== roleIds.length) {
      throw catalogError('CATALOG_NOT_FOUND', 'Catalog role not found');
    }
  }
}

function readCatalogRoleRow(
  row: Record<string, unknown>,
): IcebergRestCatalogRole {
  const catalogId = row.catalog_id;
  const id = row.role_id;
  const createdAt = Number(row.created_at_ms);
  const lastUpdatedAt = Number(row.updated_at_ms);
  const entityVersion = Number(row.entity_version);
  if (
    typeof catalogId !== 'string' || typeof id !== 'string' ||
    !Number.isSafeInteger(createdAt) || createdAt < 0 ||
    !Number.isSafeInteger(lastUpdatedAt) || lastUpdatedAt < 0 ||
    !Number.isSafeInteger(entityVersion) || entityVersion < 1 ||
    typeof row.properties_json !== 'string'
  ) {
    throw catalogError('INTERNAL_ERROR', 'Invalid stored catalog role');
  }
  let parsedProperties: unknown;
  try {
    parsedProperties = JSON.parse(row.properties_json);
  } catch (cause) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored catalog role properties', { cause },
    );
  }
  let properties: Record<string, string>;
  try {
    properties = normalizeCatalogRoleProperties(parsedProperties);
  } catch (cause) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored catalog role properties', { cause },
    );
  }
  return { catalogId, id, properties, createdAt, lastUpdatedAt, entityVersion };
}

async function requireCatalogRole(
  client: PostgreSQLClient | PostgreSQLPool,
  catalogId: string,
  roleId: string,
  lock = '',
): Promise<void> {
  const { rows } = await client.query(
    `SELECT role_id FROM ${catalogRolesTable} ` +
      'WHERE catalog_id = $1 AND role_id = $2 ' + lock,
    [catalogId, roleId],
  );
  if (!rows[0]) {
    throw catalogError('CATALOG_NOT_FOUND', 'Catalog role not found');
  }
}
