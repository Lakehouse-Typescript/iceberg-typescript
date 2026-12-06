export const catalogRolesTable = 'iceberg_catalog_authorization_roles';
export const identityRoleBindingsTable =
  'iceberg_catalog_authorization_role_bindings';
export const authorizationGrantsTable =
  'iceberg_catalog_authorization_grants';
export const authorizationAuditTable = 'iceberg_rest_authorization_audit';

export function authorizationGrantSchemaStatements(): [string, string] {
  return [
    `CREATE TABLE IF NOT EXISTS ${authorizationGrantsTable} (` +
      'catalog_id TEXT NOT NULL, subject_key TEXT NOT NULL, ' +
      'resource_key TEXT NOT NULL, action TEXT NOT NULL, ' +
      'PRIMARY KEY (catalog_id, subject_key, action, resource_key))',
    `CREATE INDEX IF NOT EXISTS ${authorizationGrantsTable}_resource ` +
      `ON ${authorizationGrantsTable} ` +
      '(catalog_id, resource_key, subject_key, action)',
  ];
}

export function authorizationAuditSchemaStatements(
  integerType: 'BIGINT' | 'INTEGER',
): [string, string, string, string] {
  return [
    `CREATE TABLE IF NOT EXISTS ${authorizationAuditTable} (` +
      'event_id TEXT PRIMARY KEY, catalog_id TEXT NOT NULL, ' +
      `occurred_at_ms ${integerType} NOT NULL, principal_id TEXT NOT NULL, ` +
      'action TEXT NOT NULL, outcome TEXT NOT NULL, ' +
      'event_json TEXT NOT NULL)',
    `CREATE INDEX IF NOT EXISTS ${authorizationAuditTable}_catalog_time ` +
      `ON ${authorizationAuditTable} ` +
      '(catalog_id, occurred_at_ms DESC, event_id DESC)',
    `CREATE INDEX IF NOT EXISTS ${authorizationAuditTable}_principal_time ` +
      `ON ${authorizationAuditTable} ` +
      '(catalog_id, principal_id, occurred_at_ms DESC, event_id DESC)',
    `CREATE INDEX IF NOT EXISTS ${authorizationAuditTable}_action_time ` +
      `ON ${authorizationAuditTable} ` +
      '(catalog_id, action, occurred_at_ms DESC, event_id DESC)',
  ];
}

export function catalogRoleSchemaStatements(
  integerType: 'BIGINT' | 'INTEGER',
): [string, string, string] {
  return [
    `CREATE TABLE IF NOT EXISTS ${catalogRolesTable} (` +
      'catalog_id TEXT NOT NULL, role_id TEXT NOT NULL, ' +
      `created_at_ms ${integerType} NOT NULL, properties_json TEXT NOT NULL ` +
      "DEFAULT '{}', entity_version " + integerType + ' NOT NULL DEFAULT 1, ' +
      `updated_at_ms ${integerType} NOT NULL DEFAULT 0, ` +
      'PRIMARY KEY (catalog_id, role_id))',
    `CREATE TABLE IF NOT EXISTS ${identityRoleBindingsTable} (` +
      'catalog_id TEXT NOT NULL, role_id TEXT NOT NULL, ' +
      'identity_role_id TEXT NOT NULL, ' +
      'PRIMARY KEY (catalog_id, role_id, identity_role_id), ' +
      `FOREIGN KEY (catalog_id, role_id) REFERENCES ${catalogRolesTable} ` +
      '(catalog_id, role_id) ON DELETE CASCADE)',
    `CREATE INDEX IF NOT EXISTS ${identityRoleBindingsTable}_identity ` +
      `ON ${identityRoleBindingsTable} ` +
      '(catalog_id, identity_role_id, role_id)',
  ];
}
