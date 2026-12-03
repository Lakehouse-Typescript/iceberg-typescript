import { fileURLToPath } from 'node:url';
import type { DatabaseSync } from 'node:sqlite';
import { catalogError } from '../../../errors.js';
import { isRecord } from '../../../../metadata/schema/values.js';
import type {
  IcebergRestAuthorizationCheck,
  IcebergRestGrantManagementStore,
  IcebergRestGrant,
  IcebergRestAuthorizationGrantChanges,
  IcebergRestAuthorizationGrantPage,
  IcebergRestAuthorizationGrantPageQuery,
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
import {
  initializeSQLiteCatalogRoles,
  SQLiteCatalogRoleStore,
} from './catalog-roles.js';

const grantsTable = 'iceberg_catalog_authorization_grants';
const defaultBusyTimeoutMs = 0;

export interface SQLiteRestAuthorizationStoreOptions {
  busyTimeoutMs?: number;
}

export class SQLiteRestAuthorizationStore
  implements IcebergRestGrantManagementStore, IcebergRestCatalogRoleStore
{
  private constructor(
    private readonly db: DatabaseSync,
    private readonly catalogRoleStore: SQLiteCatalogRoleStore,
  ) {}

  static async open(
    database: string | URL,
    options: SQLiteRestAuthorizationStoreOptions = {},
  ): Promise<SQLiteRestAuthorizationStore> {
    const busyTimeoutMs = options.busyTimeoutMs ?? defaultBusyTimeoutMs;
    if (
      !Number.isSafeInteger(busyTimeoutMs) ||
      busyTimeoutMs < 0 ||
      busyTimeoutMs > 0x7fffffff
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid SQLite authorization busy timeout',
      );
    }
    const { DatabaseSync } = await import('node:sqlite');
    const filename = database instanceof URL
      ? fileURLToPath(database)
      : database;
    const db = new DatabaseSync(filename);
    try {
      db.exec('PRAGMA busy_timeout = ' + busyTimeoutMs);
      db.exec('PRAGMA foreign_keys = ON');
      db.exec(
        `CREATE TABLE IF NOT EXISTS ${grantsTable} (` +
          'catalog_id TEXT NOT NULL, subject_key TEXT NOT NULL, ' +
          'resource_key TEXT NOT NULL, action TEXT NOT NULL, ' +
          'PRIMARY KEY (catalog_id, subject_key, action, resource_key));',
      );
      db.exec(
        `CREATE INDEX IF NOT EXISTS ${grantsTable}_resource ` +
          `ON ${grantsTable} ` +
          '(catalog_id, resource_key, subject_key, action)',
      );
      initializeSQLiteCatalogRoles(db);
      return new SQLiteRestAuthorizationStore(
        db,
        new SQLiteCatalogRoleStore(db, grantsTable),
      );
    } catch (error) {
      db.close();
      throw error;
    }
  }

  async grant(grant: IcebergRestGrant): Promise<void> {
    validateIcebergRestGrant(grant);
    const insert = () => this.db.prepare(
      `INSERT INTO ${grantsTable} ` +
        '(catalog_id, subject_key, resource_key, action) ' +
        'VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING',
    ).run(
      grant.catalogId,
      authorizationSubjectKey(grant.subject),
      authorizationResourceKey(grant.resource),
      grant.action,
    );
    if (grant.subject.type === 'catalog-role') {
      this.withTransaction(() => {
        this.catalogRoleStore.requireCatalogRole(
          grant.catalogId,
          grant.subject.id,
        );
        insert();
      });
    } else {
      insert();
    }
  }

  async revoke(grant: IcebergRestGrant): Promise<boolean> {
    validateIcebergRestGrant(grant);
    const result = this.db.prepare(
      `DELETE FROM ${grantsTable} WHERE catalog_id = ? AND ` +
        'subject_key = ? AND resource_key = ? AND action = ?',
    ).run(
      grant.catalogId,
      authorizationSubjectKey(grant.subject),
      authorizationResourceKey(grant.resource),
      grant.action,
    );
    return result.changes > 0;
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
    this.withTransaction(() => {
      this.db.prepare(
        `DELETE FROM ${grantsTable} WHERE catalog_id = ? AND ` +
          'resource_key = ?',
      ).run(catalogId, toKey);
      this.db.prepare(
        `INSERT INTO ${grantsTable} ` +
          '(catalog_id, subject_key, resource_key, action) ' +
          `SELECT catalog_id, subject_key, ?, action FROM ${grantsTable} ` +
          'WHERE catalog_id = ? AND resource_key = ? ' +
          'ON CONFLICT DO NOTHING',
      ).run(toKey, catalogId, fromKey);
      this.db.prepare(
        `DELETE FROM ${grantsTable} WHERE catalog_id = ? AND ` +
          'resource_key = ?',
      ).run(catalogId, fromKey);
    });
  }

  async removeResourceGrants(
    catalogId: string,
    resource: IcebergRestGrant['resource'],
  ): Promise<void> {
    validateAuthorizationCatalogId(catalogId);
    this.db.prepare(
      `DELETE FROM ${grantsTable} WHERE catalog_id = ? AND ` +
        'resource_key = ?',
    ).run(catalogId, authorizationResourceKey(resource));
  }

  async apply(changes: IcebergRestAuthorizationGrantChanges): Promise<void> {
    const normalized = normalizeGrantChanges(changes);
    this.withTransaction(() => {
      this.catalogRoleStore.requireCatalogRoleGrants(normalized.writes);
      const insert = this.db.prepare(
        `INSERT INTO ${grantsTable} ` +
          '(catalog_id, subject_key, resource_key, action) ' +
          'VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING',
      );
      const remove = this.db.prepare(
        `DELETE FROM ${grantsTable} WHERE catalog_id = ? AND ` +
          'subject_key = ? AND resource_key = ? AND action = ?',
      );
      for (const grant of normalized.deletes) {
        remove.run(
          grant.catalogId,
          authorizationSubjectKey(grant.subject),
          authorizationResourceKey(grant.resource),
          grant.action,
        );
      }
      for (const grant of normalized.writes) {
        insert.run(
          grant.catalogId,
          authorizationSubjectKey(grant.subject),
          authorizationResourceKey(grant.resource),
          grant.action,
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
    const rows: unknown[] = this.db.prepare(
      `SELECT subject_key, resource_key, action FROM ${grantsTable} ` +
        'WHERE catalog_id = ? ORDER BY subject_key, resource_key, action',
    ).all(catalogId);
    return rows.map((row) => readGrantRow(row, catalogId));
  }

  async listResource(
    input: IcebergRestAuthorizationGrantPageQuery,
  ): Promise<IcebergRestAuthorizationGrantPage> {
    const query = normalizeGrantPageQuery(input);
    const scope = grantPageScope(query);
    const cursor = decodeGrantPageCursor(query.pageToken, scope);
    const values: (string | number)[] = [
      query.catalogId,
      authorizationResourceKey(query.resource),
    ];
    let cursorClause = '';
    if (cursor) {
      cursorClause =
        ' AND (subject_key > ? OR ' +
        '(subject_key = ? AND action > ?))';
      values.push(cursor.subjectKey, cursor.subjectKey, cursor.action);
    }
    const rows: unknown[] = this.db.prepare(
      `SELECT subject_key, resource_key, action FROM ${grantsTable} ` +
        'WHERE catalog_id = ? AND resource_key = ?' + cursorClause +
        ' ORDER BY subject_key, action LIMIT ?',
    ).all(...values, query.pageSize + 1);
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
    this.db.exec('BEGIN');
    try {
      const catalogRoleIds = this.catalogRoleStore.resolveCatalogRoleIdsSync(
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
      const row = this.findAuthorizationGrant(keys);
      this.db.exec('COMMIT');
      return row;
    } catch (error) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        // SQLite can roll back failed statements itself.
      }
      throw error;
    }
  }

  private findAuthorizationGrant(
    keys: ReturnType<typeof authorizationCheckKeys>,
  ): boolean {
    if (
      keys.subjectKeys.length === 0 || keys.resourceKeys.length === 0 ||
      keys.actions.length === 0
    ) {
      return false;
    }
    const subjects = keys.subjectKeys.map(() => '?').join(', ');
    const resources = keys.resourceKeys.map(() => '?').join(', ');
    const actions = keys.actions.map(() => '?').join(', ');
    return this.db.prepare(
      `SELECT 1 FROM ${grantsTable} WHERE catalog_id = ? AND ` +
        `subject_key IN (${subjects}) AND ` +
        `resource_key IN (${resources}) AND action IN (${actions}) LIMIT 1`,
    ).get(
      keys.catalogId,
      ...keys.subjectKeys,
      ...keys.resourceKeys,
      ...keys.actions,
    ) !== undefined;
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

  close(): void {
    this.db.close();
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

function readGrantRow(row: unknown, catalogId: string): IcebergRestGrant {
  if (
    !isRecord(row) ||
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

