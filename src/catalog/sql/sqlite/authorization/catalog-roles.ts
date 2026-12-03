import type { DatabaseSync } from 'node:sqlite';
import { catalogError } from '../../../errors.js';
import { isRecord } from '../../../../metadata/schema/values.js';
import {
  normalizeCatalogRoleProperties,
  normalizeCatalogRoleReference,
  normalizeCatalogRoleVersion,
  normalizeIdentityRoleId,
} from '../../../server/catalog-roles.js';
import {
  authorizationSubjectKey,
} from '../../../server/authorization.js';
import type {
  IcebergRestCatalogRole,
  IcebergRestCatalogRoleStore,
  IcebergRestGrant,
} from '../../../server/types.js';

export const catalogRolesTable = 'iceberg_catalog_authorization_roles';
export const identityRoleBindingsTable =
  'iceberg_catalog_authorization_role_bindings';

export function initializeSQLiteCatalogRoles(db: DatabaseSync): void {
  db.exec(
    `CREATE TABLE IF NOT EXISTS ${catalogRolesTable} (` +
      'catalog_id TEXT NOT NULL, role_id TEXT NOT NULL, ' +
      "created_at_ms INTEGER NOT NULL, properties_json TEXT NOT NULL " +
      "DEFAULT '{}', entity_version INTEGER NOT NULL DEFAULT 1, " +
      'updated_at_ms INTEGER NOT NULL DEFAULT 0, ' +
      'PRIMARY KEY (catalog_id, role_id));' +
      `CREATE TABLE IF NOT EXISTS ${identityRoleBindingsTable} (` +
      'catalog_id TEXT NOT NULL, role_id TEXT NOT NULL, ' +
      'identity_role_id TEXT NOT NULL, ' +
      'PRIMARY KEY (catalog_id, role_id, identity_role_id), ' +
      `FOREIGN KEY (catalog_id, role_id) REFERENCES ${catalogRolesTable} ` +
      '(catalog_id, role_id) ON DELETE CASCADE);' +
      `CREATE INDEX IF NOT EXISTS ${identityRoleBindingsTable}_identity ` +
      `ON ${identityRoleBindingsTable} ` +
      '(catalog_id, identity_role_id, role_id)',
  );
  db.exec('BEGIN IMMEDIATE');
  try {
    ensureSQLiteColumn(
      db,
      catalogRolesTable,
      'properties_json',
      "TEXT NOT NULL DEFAULT '{}'",
    );
    ensureSQLiteColumn(
      db,
      catalogRolesTable,
      'entity_version',
      'INTEGER NOT NULL DEFAULT 1',
    );
    ensureSQLiteColumn(
      db,
      catalogRolesTable,
      'updated_at_ms',
      'INTEGER NOT NULL DEFAULT 0',
    );
    db.exec(
      `UPDATE ${catalogRolesTable} SET updated_at_ms = created_at_ms ` +
        'WHERE updated_at_ms = 0',
    );
    db.exec('COMMIT');
  } catch (error) {
    try {
      db.exec('ROLLBACK');
    } catch {
      // Failed schema operations can roll back their transaction.
    }
    throw error;
  }
}

export class SQLiteCatalogRoleStore implements IcebergRestCatalogRoleStore {
  constructor(
    private readonly db: DatabaseSync,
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
    const result = this.db.prepare(
      `INSERT INTO ${catalogRolesTable} ` +
        '(catalog_id, role_id, created_at_ms, properties_json, ' +
        'entity_version, updated_at_ms) VALUES (?, ?, ?, ?, 1, ?) ' +
        'ON CONFLICT DO NOTHING',
    ).run(
      reference.catalogId,
      reference.roleId,
      createdAt,
      JSON.stringify(properties),
      createdAt,
    );
    if (result.changes === 0) {
      throw catalogError(
        'CATALOG_ALREADY_EXISTS', 'Catalog role already exists',
      );
    }
    return {
      catalogId: reference.catalogId,
      id: reference.roleId,
      properties,
      createdAt,
      lastUpdatedAt: createdAt,
      entityVersion: 1,
    };
  }

  async listCatalogRoles(catalogId: string): Promise<IcebergRestCatalogRole[]> {
    validateRoleCatalogId(catalogId);
    const rows: unknown[] = this.db.prepare(
      `SELECT catalog_id, role_id, created_at_ms, properties_json, ` +
        `entity_version, updated_at_ms FROM ${catalogRolesTable} ` +
        'WHERE catalog_id = ? ORDER BY role_id',
    ).all(catalogId);
    return rows.map(readCatalogRoleRow);
  }

  async getCatalogRole(
    catalogId: string,
    roleId: string,
  ): Promise<IcebergRestCatalogRole | undefined> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    const row: unknown = this.db.prepare(
      `SELECT catalog_id, role_id, created_at_ms, properties_json, ` +
        `entity_version, updated_at_ms FROM ${catalogRolesTable} ` +
        'WHERE catalog_id = ? AND role_id = ?',
    ).get(reference.catalogId, reference.roleId);
    return row === undefined ? undefined : readCatalogRoleRow(row);
  }

  async updateCatalogRole(input: {
    catalogId: string;
    id: string;
    currentVersion: number;
    properties: Readonly<Record<string, string>>;
  }): Promise<IcebergRestCatalogRole> {
    const reference = normalizeCatalogRoleReference(input.catalogId, input.id);
    const currentVersion = normalizeCatalogRoleVersion(input.currentVersion);
    const properties = normalizeCatalogRoleProperties(input.properties);
    const updatedAt = Date.now();
    const row: unknown = this.db.prepare(
      `UPDATE ${catalogRolesTable} SET properties_json = ?, ` +
        'entity_version = entity_version + 1, updated_at_ms = ? ' +
        'WHERE catalog_id = ? AND role_id = ? AND entity_version = ? ' +
        'RETURNING catalog_id, role_id, created_at_ms, properties_json, ' +
        'entity_version, updated_at_ms',
    ).get(
      JSON.stringify(properties),
      updatedAt,
      reference.catalogId,
      reference.roleId,
      currentVersion,
    );
    if (row !== undefined) {
      return readCatalogRoleRow(row);
    }
    if (!(await this.getCatalogRole(reference.catalogId, reference.roleId))) {
      throw catalogError('CATALOG_NOT_FOUND', 'Catalog role not found');
    }
    throw catalogError('COMMIT_CONFLICT', 'Catalog role version changed');
  }

  async deleteCatalogRole(catalogId: string, roleId: string): Promise<boolean> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    let deleted = false;
    this.withTransaction(() => {
      const exists = this.db.prepare(
        `SELECT 1 FROM ${catalogRolesTable} ` +
          'WHERE catalog_id = ? AND role_id = ?',
      ).get(reference.catalogId, reference.roleId);
      if (exists === undefined) {
        return;
      }
      this.db.prepare(
        `DELETE FROM ${this.grantsTable} ` +
          'WHERE catalog_id = ? AND subject_key = ?',
      ).run(
        reference.catalogId,
        authorizationSubjectKey({ type: 'catalog-role', id: reference.roleId }),
      );
      const result = this.db.prepare(
        `DELETE FROM ${catalogRolesTable} ` +
          'WHERE catalog_id = ? AND role_id = ?',
      ).run(reference.catalogId, reference.roleId);
      deleted = result.changes > 0;
    });
    return deleted;
  }

  async bindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<void> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    const identityId = normalizeIdentityRoleId(identityRoleId);
    this.withTransaction(() => {
      this.requireCatalogRole(reference.catalogId, reference.roleId);
      this.db.prepare(
        `INSERT INTO ${identityRoleBindingsTable} ` +
          '(catalog_id, role_id, identity_role_id) VALUES (?, ?, ?) ' +
          'ON CONFLICT DO NOTHING',
      ).run(reference.catalogId, reference.roleId, identityId);
    });
  }

  async unbindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<boolean> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    const identityId = normalizeIdentityRoleId(identityRoleId);
    let removed = false;
    this.withTransaction(() => {
      this.requireCatalogRole(reference.catalogId, reference.roleId);
      const result = this.db.prepare(
        `DELETE FROM ${identityRoleBindingsTable} ` +
          'WHERE catalog_id = ? AND role_id = ? AND identity_role_id = ?',
      ).run(reference.catalogId, reference.roleId, identityId);
      removed = result.changes > 0;
    });
    return removed;
  }

  async listIdentityRoles(
    catalogId: string,
    roleId: string,
  ): Promise<string[]> {
    const reference = normalizeCatalogRoleReference(catalogId, roleId);
    this.requireCatalogRole(reference.catalogId, reference.roleId);
    const rows: unknown[] = this.db.prepare(
      `SELECT identity_role_id FROM ${identityRoleBindingsTable} ` +
        'WHERE catalog_id = ? AND role_id = ? ORDER BY identity_role_id',
    ).all(reference.catalogId, reference.roleId);
    return rows.map((row) => {
      if (!isRecord(row) || typeof row.identity_role_id !== 'string') {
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
    return this.resolveCatalogRoleIdsSync(catalogId, identityRoleIds);
  }

  resolveCatalogRoleIdsSync(
    catalogId: string,
    identityRoleIds: readonly string[],
  ): string[] {
    validateRoleCatalogId(catalogId);
    const identities = [...new Set(identityRoleIds.map(
      normalizeIdentityRoleId,
    ))];
    if (identities.length === 0) {
      return [];
    }
    const placeholders = identities.map(() => '?').join(', ');
    const rows: unknown[] = this.db.prepare(
      `SELECT DISTINCT role_id FROM ${identityRoleBindingsTable} ` +
        'WHERE catalog_id = ? AND identity_role_id IN (' + placeholders + ') ' +
        'ORDER BY role_id',
    ).all(catalogId, ...identities);
    return rows.map((row) => {
      if (!isRecord(row) || typeof row.role_id !== 'string') {
        throw catalogError('INTERNAL_ERROR', 'Invalid stored catalog role');
      }
      return row.role_id;
    });
  }

  requireCatalogRole(catalogId: string, roleId: string): void {
    if (this.db.prepare(
      `SELECT 1 FROM ${catalogRolesTable} ` +
        'WHERE catalog_id = ? AND role_id = ?',
    ).get(catalogId, roleId) === undefined) {
      throw catalogError('CATALOG_NOT_FOUND', 'Catalog role not found');
    }
  }

  requireCatalogRoleGrants(grants: readonly IcebergRestGrant[]): void {
    const catalogId = grants[0]?.catalogId;
    for (const roleId of new Set(grants.flatMap((grant) =>
      grant.subject.type === 'catalog-role' ? [grant.subject.id] : []
    ))) {
      if (catalogId === undefined) {
        throw catalogError('INVALID_ARGUMENT', 'Missing grant catalog ID');
      }
      this.requireCatalogRole(catalogId, roleId);
    }
  }

  private withTransaction(work: () => void): void {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      work();
      this.db.exec('COMMIT');
    } catch (error) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        // SQLite can roll back failed statements itself.
      }
      throw error;
    }
  }
}

function readCatalogRoleRow(row: unknown): IcebergRestCatalogRole {
  if (!isRecord(row) || typeof row.properties_json !== 'string') {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored catalog role properties',
    );
  }
  let properties: Record<string, string>;
  try {
    const parsed: unknown = JSON.parse(row.properties_json);
    properties = normalizeCatalogRoleProperties(parsed);
  } catch (cause) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored catalog role properties', { cause },
    );
  }
  if (
    !('catalog_id' in row) || typeof row.catalog_id !== 'string' ||
    !('role_id' in row) || typeof row.role_id !== 'string' ||
    !('created_at_ms' in row) || typeof row.created_at_ms !== 'number' ||
    !Number.isSafeInteger(row.created_at_ms) || row.created_at_ms < 0 ||
    !('updated_at_ms' in row) || typeof row.updated_at_ms !== 'number' ||
    !Number.isSafeInteger(row.updated_at_ms) || row.updated_at_ms < 0 ||
    !('entity_version' in row) || typeof row.entity_version !== 'number' ||
    !Number.isSafeInteger(row.entity_version) || row.entity_version < 1
  ) {
    throw catalogError('INTERNAL_ERROR', 'Invalid stored catalog role');
  }
  return {
    catalogId: row.catalog_id,
    id: row.role_id,
    properties,
    createdAt: row.created_at_ms,
    lastUpdatedAt: row.updated_at_ms,
    entityVersion: row.entity_version,
  };
}

function ensureSQLiteColumn(
  db: DatabaseSync,
  table: string,
  column: string,
  definition: string,
): void {
  const rows: unknown[] = db.prepare(`PRAGMA table_info(${table})`).all();
  const exists = rows.some((row) =>
    Boolean(
      row && typeof row === 'object' && 'name' in row && row.name === column,
    )
  );
  if (!exists) {
    db.exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${definition}`);
  }
}

function validateRoleCatalogId(catalogId: string): void {
  if (typeof catalogId !== 'string' || !catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid role catalog ID');
  }
}
