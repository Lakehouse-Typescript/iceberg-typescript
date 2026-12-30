import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  PostgreSQLRestAuthorizationStore,
  movePostgreSQLResourceGrants,
  removePostgreSQLNamespaceGrants,
  removePostgreSQLResourceGrants,
} from '../../../dist/catalog/sql/postgres/authorization/authorization.js';

const catalogId = 'warehouse-a';
const catalog = { type: 'catalog' };
const table = {
  type: 'table',
  identifier: { namespace: ['team', 'events'], name: 'records' },
};
const principal = { type: 'principal', id: 'user:1' };
const hasCode = (code) => (error) => error?.icebergCode === code;

function database() {
  const calls = [];
  const grants = new Map();
  const roles = new Map();
  const bindings = new Set();
  const roleKey = (catalog, id) => JSON.stringify([catalog, id]);
  const bindingKey = (catalog, role, identity) =>
    JSON.stringify([catalog, role, identity]);
  const grantKey = (catalog, subject, resource, action) =>
    JSON.stringify([catalog, subject, resource, action]);
  const uniqueError = () => Object.assign(new Error('duplicate key'), {
    code: '23505',
  });
  const rows = (items, rowCount = items.length) => ({ rows: items, rowCount });

  async function query(sql, values = []) {
    calls.push({ sql, values });
    if (sql === 'BEGIN' || sql === 'COMMIT' || sql === 'ROLLBACK') {
      return rows([]);
    }
    if (sql.startsWith('INSERT INTO iceberg_catalog_authorization_roles')) {
      const [catalog, id, createdAt, properties] = values;
      const key = roleKey(catalog, id);
      if (roles.has(key)) {
        throw uniqueError();
      }
      const role = {
        catalog_id: catalog,
        role_id: id,
        created_at_ms: createdAt,
        properties_json: properties,
        entity_version: 1,
        updated_at_ms: createdAt,
      };
      roles.set(key, role);
      return rows([role]);
    }
    if (sql.startsWith('UPDATE iceberg_catalog_authorization_roles SET')) {
      const [properties, updatedAt, catalog, id, version] = values;
      const role = roles.get(roleKey(catalog, id));
      if (!role || Number(role.entity_version) !== version) {
        return rows([]);
      }
      role.properties_json = properties;
      role.entity_version++;
      role.updated_at_ms = updatedAt;
      return rows([role]);
    }
    if (sql.startsWith('DELETE FROM iceberg_catalog_authorization_roles')) {
      const [catalog, id] = values;
      const deleted = roles.delete(roleKey(catalog, id));
      if (deleted) {
        for (const item of bindings) {
          if (JSON.parse(item)[0] === catalog && JSON.parse(item)[1] === id) {
            bindings.delete(item);
          }
        }
      }
      return rows([], Number(deleted));
    }
    if (sql.startsWith(
      'SELECT role_id FROM iceberg_catalog_authorization_roles'
    )) {
      if (sql.includes('role_id = ANY')) {
        const [catalog, ids] = values;
        return rows(ids.filter((id) => roles.has(roleKey(catalog, id))).map(
          (roleId) => ({ role_id: roleId }),
        ));
      }
      const role = roles.get(roleKey(values[0], values[1]));
      return rows(role ? [{ role_id: role.role_id }] : []);
    }
    if (sql.startsWith('SELECT catalog_id, role_id, created_at_ms')) {
      const [catalog, id] = values;
      const found = [...roles.values()].filter((role) =>
        role.catalog_id === catalog && (id === undefined || role.role_id === id)
      ).sort((left, right) => left.role_id.localeCompare(right.role_id));
      return rows(found);
    }
    if (sql.startsWith(
      'SELECT role_id FROM iceberg_catalog_authorization_role_bindings'
    )) {
      const [catalog, identities] = values;
      const found = [...bindings].map((item) => JSON.parse(item)).filter(
        ([boundCatalog, , identity]) =>
          boundCatalog === catalog && identities.includes(identity),
      ).map(([, roleId]) => ({ role_id: roleId }));
      return rows(found);
    }
    if (sql.startsWith(
      'SELECT DISTINCT role_id FROM iceberg_catalog_authorization_role_bindings'
    )) {
      const [catalog, identities] = values;
      const found = [...bindings].map((item) => JSON.parse(item)).filter(
        ([boundCatalog, , identity]) =>
          boundCatalog === catalog && identities.includes(identity),
      ).map(([, roleId]) => roleId);
      return rows([...new Set(found)].sort().map((roleId) => ({
        role_id: roleId,
      })));
    }
    if (sql.startsWith(
      'SELECT identity_role_id FROM iceberg_catalog_authorization_role_bindings'
    )) {
      const [catalog, role] = values;
      const found = [...bindings].map((item) => JSON.parse(item)).filter(
        ([boundCatalog, boundRole]) =>
          boundCatalog === catalog && boundRole === role,
      ).map(([, , identityRoleId]) => ({
        identity_role_id: identityRoleId,
      }));
      return rows(found.sort((left, right) =>
        left.identity_role_id.localeCompare(right.identity_role_id)
      ));
    }
    if (sql.startsWith(
      'INSERT INTO iceberg_catalog_authorization_role_bindings'
    )) {
      const key = bindingKey(...values);
      bindings.add(key);
      return rows([]);
    }
    if (sql.startsWith(
      'DELETE FROM iceberg_catalog_authorization_role_bindings'
    )) {
      const deleted = bindings.delete(bindingKey(...values));
      return rows([], Number(deleted));
    }
    if (sql.startsWith('INSERT INTO iceberg_catalog_authorization_grants')) {
      const [catalog, subject, resource, action] = values;
      grants.set(grantKey(catalog, subject, resource, action), {
        catalog_id: catalog,
        subject_key: subject,
        resource_key: resource,
        action,
      });
      return rows([]);
    }
    if (sql.startsWith('DELETE FROM iceberg_catalog_authorization_grants')) {
      if (values.length === 2) {
        const [catalog, subject] = values;
        let deleted = 0;
        for (const [key, grant] of grants) {
          if (grant.catalog_id === catalog && grant.subject_key === subject) {
            grants.delete(key);
            deleted++;
          }
        }
        return rows([], deleted);
      }
      const [catalog, subject, resource, action] = values;
      const deleted = grants.delete(
        grantKey(catalog, subject, resource, action),
      );
      return rows([], Number(deleted));
    }
    if (sql.startsWith(
      'SELECT subject_key, resource_key, action FROM ' +
        'iceberg_catalog_authorization_grants'
    )) {
      let found = [...grants.values()].filter((grant) =>
        grant.catalog_id === values[0]
      );
      if (sql.includes('resource_key = $2')) {
        found = found.filter((grant) => grant.resource_key === values[1]);
        if (values.length === 6) {
          const [subjectKey, , action] = values.slice(2, 5);
          found = found.filter((grant) =>
            grant.subject_key > subjectKey ||
            grant.subject_key === subjectKey && grant.action > action
          );
        }
        found.sort((left, right) =>
          left.subject_key.localeCompare(right.subject_key) ||
          left.action.localeCompare(right.action)
        );
        found = found.slice(0, values.at(-1));
      } else {
        found.sort((left, right) =>
          left.subject_key.localeCompare(right.subject_key) ||
          left.resource_key.localeCompare(right.resource_key) ||
          left.action.localeCompare(right.action)
        );
      }
      return rows(found);
    }
    if (sql.startsWith('SELECT 1 FROM iceberg_catalog_authorization_grants')) {
      const [catalog, subjects, resources, actions] = values;
      const found = [...grants.values()].some((grant) =>
        grant.catalog_id === catalog && subjects.includes(grant.subject_key) &&
        resources.includes(grant.resource_key) && actions.includes(grant.action)
      );
      return rows(found ? [{ '?column?': 1 }] : []);
    }
    return rows([]);
  }

  return {
    calls,
    grants,
    roles,
    bindings,
    pool: {
      query,
      async connect() {
        return { query, release() {} };
      },
    },
  };
}

const grant = (subject, resource, action) => ({
  catalogId,
  subject,
  resource,
  action,
});

test('builds PostgreSQL grant move and removal queries', async () => {
  const calls = [];
  const client = {
    async query(sql, values) {
      calls.push({ sql, values });
      return { rows: [], rowCount: 0 };
    },
  };

  await movePostgreSQLResourceGrants(client, catalogId, 'from', 'to');
  await removePostgreSQLResourceGrants(client, catalogId, 'table:records');
  await removePostgreSQLNamespaceGrants(client, catalogId, ['team', 'events']);

  assert.equal(calls.length, 3);
  assert.match(calls[0].sql, /source_grants AS MATERIALIZED/);
  assert.deepEqual(calls[0].values, [catalogId, 'from', 'to']);
  assert.match(
    calls[1].sql,
    /^DELETE FROM iceberg_catalog_authorization_grants/,
  );
  assert.deepEqual(calls[1].values, [catalogId, 'table:records']);
  assert.match(calls[2].sql, /resource_key = \$2 OR/);
  assert.equal(calls[2].values[0], catalogId);
  assert.equal(calls[2].values.length, 6);
});

test('PostgreSQL grants resolve resource hierarchy and bound catalog roles',
  async () => {
    const db = database();
    const store = await PostgreSQLRestAuthorizationStore.open(db.pool);
    const role = await store.createCatalogRole({
      catalogId,
      id: 'warehouse-reader',
      properties: { description: 'Read warehouse tables' },
    });
    assert.equal(role.entityVersion, 1);
    assert.deepEqual(await store.getCatalogRole(catalogId, role.id), role);
    assert.deepEqual(await store.listCatalogRoles(catalogId), [role]);

    await store.bindIdentityRole(catalogId, role.id, 'identity:analyst');
    await store.bindIdentityRole(catalogId, role.id, 'identity:analyst');
    await store.bindIdentityRole(catalogId, role.id, 'identity:operator');
    assert.deepEqual(await store.listIdentityRoles(catalogId, role.id), [
      'identity:analyst',
      'identity:operator',
    ]);
    assert.deepEqual(await store.resolveCatalogRoleIds(catalogId, [
      'identity:operator',
      'identity:analyst',
      'identity:operator',
    ]), [role.id]);
    assert.deepEqual(await store.resolveCatalogRoleIds(catalogId, []), []);

    const principalGrant = grant(principal, table, 'table.read.*');
    const catalogRoleGrant = grant(
      { type: 'catalog-role', id: role.id },
      catalog,
      '*',
    );
    await store.grant(principalGrant);
    await store.grant(principalGrant);
    await store.grant(catalogRoleGrant);
    assert.equal((await store.list(catalogId)).length, 2);
    const hierarchy = [
      catalog,
      { type: 'namespace', namespace: ['team'] },
      { type: 'namespace', namespace: ['team', 'events'] },
      table,
    ];
    assert.equal(await store.isAllowed({
      catalogId,
      principal: { id: principal.id },
      resources: hierarchy,
      action: 'table.read.metadata',
    }), true);
    assert.equal(await store.isAllowedWithCatalogRoles({
      catalogId,
      principal: { id: 'another-user' },
      resources: hierarchy,
      action: 'table.delete',
    }, ['identity:analyst']), true);
    assert.equal(await store.isAllowed({
      catalogId,
      principal: { id: 'another-user' },
      resources: [table],
      action: 'table.delete',
    }), false);

    assert.equal(await store.unbindIdentityRole(
      catalogId, role.id, 'identity:analyst',
    ), true);
    assert.equal(await store.unbindIdentityRole(
      catalogId, role.id, 'identity:analyst',
    ), false);
    await store.grant(
      grant({ type: 'role', id: 'identity:operator' }, table, 'table.read'),
    );
    assert.equal(await store.isAllowed({
      catalogId,
      principal: { id: 'operator-user', roles: ['identity:operator'] },
      resources: [table],
      action: 'table.read',
    }), true);

    assert.equal(await store.deleteCatalogRole(catalogId, role.id), true);
    assert.equal(await store.deleteCatalogRole(catalogId, role.id), false);
    assert.equal(await store.getCatalogRole(catalogId, role.id), undefined);
    await assert.rejects(store.listIdentityRoles(catalogId, role.id),
      hasCode('CATALOG_NOT_FOUND'));
    assert.equal((await store.list(catalogId)).some((item) =>
      item.subject.type === 'catalog-role'
    ), false);
  },
);

test('PostgreSQL grants page, update and reject invalid persisted access data',
  async () => {
    const db = database();
    const store = await PostgreSQLRestAuthorizationStore.open(db.pool);
    const role = await store.createCatalogRole({ catalogId, id: 'editor' });
    const updated = await store.updateCatalogRole({
      catalogId,
      id: role.id,
      currentVersion: role.entityVersion,
      properties: { owner: 'platform' },
    });
    assert.equal(updated.entityVersion, 2);
    await assert.rejects(store.updateCatalogRole({
      catalogId,
      id: role.id,
      currentVersion: role.entityVersion,
      properties: {},
    }), hasCode('COMMIT_CONFLICT'));
    await assert.rejects(store.updateCatalogRole({
      catalogId,
      id: 'missing',
      currentVersion: 1,
      properties: {},
    }), hasCode('CATALOG_NOT_FOUND'));
    await assert.rejects(store.createCatalogRole({ catalogId, id: role.id }),
      hasCode('CATALOG_ALREADY_EXISTS'));

    const grants = [
      grant({ type: 'principal', id: 'user:a' }, catalog, 'catalog.read'),
      grant({ type: 'principal', id: 'user:b' }, catalog, 'catalog.read'),
      grant({ type: 'role', id: 'analyst' }, catalog, 'catalog.read'),
    ];
    await store.apply({ catalogId, writes: grants, deletes: [] });
    const first = await store.listResource({
      catalogId,
      resource: catalog,
      pageToken: '',
      pageSize: 2,
    });
    assert.equal(first.grants.length, 2);
    assert.ok(first.nextPageToken);
    const second = await store.listResource({
      catalogId,
      resource: catalog,
      pageToken: first.nextPageToken,
      pageSize: 2,
    });
    assert.equal(second.grants.length, 1);
    assert.equal(second.nextPageToken, null);
    await assert.rejects(store.listResource({
      catalogId,
      resource: table,
      pageToken: first.nextPageToken,
      pageSize: 2,
    }), hasCode('INVALID_ARGUMENT'));

    await store.apply({ catalogId, writes: [], deletes: [grants[0]] });
    assert.equal((await store.list(catalogId)).length, 2);
    await assert.rejects(store.listResource({
      catalogId,
      resource: catalog,
      pageToken: '',
      pageSize: 0,
    }), hasCode('INVALID_ARGUMENT'));

    const extra = grant(principal, table, 'table.read');
    await store.apply({ catalogId, writes: [extra, extra], deletes: [] });
    assert.equal(await store.revoke(extra), true);
    assert.equal(await store.revoke(extra), false);
    await assert.rejects(store.apply({
      catalogId,
      writes: [grants[0]],
      deletes: [grants[0]],
    }), hasCode('INVALID_ARGUMENT'));
    await assert.rejects(store.apply({
      catalogId,
      writes: [grant({ type: 'catalog-role', id: 'missing' }, catalog, '*')],
      deletes: [],
    }), hasCode('CATALOG_NOT_FOUND'));
    await assert.rejects(store.grant(
      grant({ type: 'catalog-role', id: 'missing' }, catalog, '*'),
    ), hasCode('CATALOG_NOT_FOUND'));
    await assert.rejects(store.list(' '), hasCode('INVALID_ARGUMENT'));

    const movedTable = {
      ...table,
      identifier: { ...table.identifier, name: 'renamed' },
    };
    const beforeRename = db.calls.length;
    await store.renameResourceGrants(catalogId, table, table);
    assert.equal(db.calls.length, beforeRename);
    await store.renameResourceGrants(catalogId, table, movedTable);
    await store.removeResourceGrants(catalogId, movedTable);
    await assert.rejects(
      store.renameResourceGrants(' ', table, movedTable),
      hasCode('INVALID_ARGUMENT'),
    );
    await assert.rejects(
      store.removeResourceGrants(' ', movedTable),
      hasCode('INVALID_ARGUMENT'),
    );

    db.roles.get(JSON.stringify([catalogId, role.id])).properties_json = '{';
    await assert.rejects(store.getCatalogRole(catalogId, role.id),
      hasCode('INTERNAL_ERROR'));
    db.grants.set('corrupt', {
      catalog_id: catalogId,
      subject_key: 'not-json',
      resource_key: 'catalog',
      action: 'catalog.read',
    });
    await assert.rejects(store.list(catalogId), hasCode('INTERNAL_ERROR'));
  },
);
