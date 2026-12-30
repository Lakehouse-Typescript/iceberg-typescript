import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import {
  SQLiteRestAuthorizationAuditStore,
  SQLiteRestAuthorizationStore,
} from '../../../dist/entrypoints/sql.js';

const catalogId = 'warehouse-a';
const table = {
  type: 'table',
  identifier: { namespace: ['team', 'events'], name: 'records' },
};
const catalog = { type: 'catalog' };
const principal = { type: 'principal', id: 'user:1' };
const hasCode = (code) => (error) => error?.icebergCode === code;

async function database(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-authorization-store-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return join(root, 'authorization.db');
}

async function openStore(t, path) {
  const store = await SQLiteRestAuthorizationStore.open(path);
  t.after(() => store.close());
  return store;
}

const grant = (subject, resource, action) => ({
  catalogId,
  subject,
  resource,
  action,
});

test('SQLite grants resolve hierarchy and catalog-role bindings', async (t) => {
  const path = await database(t);
  const store = await openStore(t, path);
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
  assert.deepEqual(
    await store.listIdentityRoles(catalogId, role.id),
    ['identity:analyst', 'identity:operator'],
  );
  assert.deepEqual(
    await store.resolveCatalogRoleIds(catalogId, [
      'identity:operator', 'identity:analyst', 'identity:operator',
    ]),
    [role.id],
  );
  assert.deepEqual(
    await store.resolveCatalogRoleIds(catalogId, []),
    [],
  );

  const principalGrant = grant(principal, table, 'table.read.*');
  const roleGrant = grant({ type: 'catalog-role', id: role.id }, catalog, '*');
  await store.grant(principalGrant);
  await store.grant(principalGrant);
  await store.grant(roleGrant);
  assert.equal((await store.list(catalogId)).length, 2);
  assert.equal(await store.isAllowed({
    catalogId,
    principal: { id: principal.id },
    resources: [
      catalog,
      { type: 'namespace', namespace: ['team'] },
      { type: 'namespace', namespace: ['team', 'events'] },
      table,
    ],
    action: 'table.read.metadata',
  }), true);
  assert.equal(await store.isAllowedWithCatalogRoles({
    catalogId,
    principal: { id: 'another-user' },
    resources: [
      catalog,
      { type: 'namespace', namespace: ['team'] },
      { type: 'namespace', namespace: ['team', 'events'] },
      table,
    ],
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
  await assert.rejects(
    store.listIdentityRoles(catalogId, role.id),
    hasCode('CATALOG_NOT_FOUND'),
  );
  assert.equal(
    (await store.list(catalogId)).some(
      (item) => item.subject.type === 'catalog-role',
    ),
    false,
  );
});

test('SQLite grants apply atomically with versioned roles', async (t) => {
  const path = await database(t);
  const store = await openStore(t, path);
  const role = await store.createCatalogRole({ catalogId, id: 'editor' });
  const updated = await store.updateCatalogRole({
    catalogId,
    id: role.id,
    currentVersion: role.entityVersion,
    properties: { owner: 'platform' },
  });
  assert.equal(updated.entityVersion, 2);
  assert.deepEqual(updated.properties, { owner: 'platform' });
  await assert.rejects(
    store.updateCatalogRole({
      catalogId,
      id: role.id,
      currentVersion: role.entityVersion,
      properties: {},
    }),
    hasCode('COMMIT_CONFLICT'),
  );
  await assert.rejects(
    store.updateCatalogRole({
      catalogId,
      id: 'missing',
      currentVersion: 1,
      properties: {},
    }),
    hasCode('CATALOG_NOT_FOUND'),
  );
  await assert.rejects(
    store.createCatalogRole({ catalogId, id: role.id }),
    hasCode('CATALOG_ALREADY_EXISTS'),
  );

  const first = grant(principal, table, 'table.read');
  const second = grant({ type: 'role', id: 'analyst' }, table, 'table.read');
  await store.apply({ catalogId, writes: [first, second], deletes: [] });
  await store.apply({ catalogId, writes: [first], deletes: [] });
  assert.equal((await store.list(catalogId)).length, 2);
  await store.apply({ catalogId, writes: [], deletes: [first] });
  assert.equal((await store.list(catalogId)).length, 1);
  assert.equal(await store.revoke(second), true);
  assert.equal(await store.revoke(second), false);

  const valid = grant(principal, catalog, 'catalog.read');
  const missingRole = grant(
    { type: 'catalog-role', id: 'does-not-exist' },
    catalog,
    'catalog.read',
  );
  await assert.rejects(
    store.apply({ catalogId, writes: [valid, missingRole], deletes: [] }),
    hasCode('CATALOG_NOT_FOUND'),
  );
  assert.deepEqual(await store.list(catalogId), []);
  await assert.rejects(store.grant(missingRole), hasCode('CATALOG_NOT_FOUND'));
  await assert.rejects(store.list(' '), hasCode('INVALID_ARGUMENT'));
  await assert.rejects(
    store.apply({ catalogId, writes: [valid], deletes: [valid] }),
    hasCode('INVALID_ARGUMENT'),
  );
});

test('SQLite grant pages are scoped to their resource', async (t) => {
  const path = await database(t);
  const store = await openStore(t, path);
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
  await assert.rejects(
    store.listResource({
      catalogId,
      resource: table,
      pageToken: first.nextPageToken,
      pageSize: 2,
    }),
    hasCode('INVALID_ARGUMENT'),
  );
  await assert.rejects(
    store.listResource({
      catalogId, resource: catalog, pageToken: '', pageSize: 0,
    }),
    hasCode('INVALID_ARGUMENT'),
  );
  await assert.rejects(
    store.listResource({
      catalogId: '', resource: catalog, pageToken: '', pageSize: 1,
    }),
    hasCode('INVALID_ARGUMENT'),
  );
});

test('SQLite audit store validates, filters and pages decisions', async (t) => {
  const path = await database(t);
  const audit = await SQLiteRestAuthorizationAuditStore.open(
    pathToFileURL(path),
  );
  t.after(() => audit.close());
  const events = [
    {
      id: '11111111-1111-4111-8111-111111111111',
      occurredAt: 1000,
      catalogId,
      principal: { id: 'user:1', roles: ['analyst'] },
      action: 'table.read',
      resources: [table, catalog],
      outcome: 'allowed',
    },
    {
      id: '22222222-2222-4222-8222-222222222222',
      occurredAt: 2000,
      catalogId,
      principal: { id: 'user:2' },
      action: 'table.delete',
      resources: [table],
      outcome: 'denied',
    },
    {
      id: '33333333-3333-4333-8333-333333333333',
      occurredAt: 3000,
      catalogId,
      principal: { id: 'user:1' },
      action: 'catalog.read',
      resources: [catalog],
      outcome: 'error',
    },
  ];
  for (const event of events) {
    await audit.record(event);
  }

  const first = await audit.list({ catalogId, pageToken: '', pageSize: 1 });
  assert.deepEqual(first.events, [events[2]]);
  assert.ok(first.nextPageToken);
  const second = await audit.list({
    catalogId,
    pageToken: first.nextPageToken,
    pageSize: 1,
  });
  assert.deepEqual(second.events, [events[1]]);
  const filtered = await audit.list({
    catalogId,
    principalId: 'user:1',
    action: 'table.read',
    outcome: 'allowed',
    pageToken: '',
    pageSize: 10,
  });
  assert.deepEqual(filtered.events, [events[0]]);
  await assert.rejects(
    audit.list({
      catalogId,
      principalId: 'user:1',
      pageToken: first.nextPageToken,
      pageSize: 10,
    }),
    hasCode('INVALID_ARGUMENT'),
  );
  await assert.rejects(
    audit.record({ ...events[0], id: 'invalid' }),
    hasCode('INVALID_ARGUMENT'),
  );
  await assert.rejects(
    audit.list({ catalogId, pageToken: '', pageSize: 0 }),
    hasCode('INVALID_ARGUMENT'),
  );
  await assert.rejects(
    audit.list({ catalogId, pageToken: '', pageSize: 1, outcome: 'unknown' }),
    hasCode('INVALID_ARGUMENT'),
  );

  const db = new DatabaseSync(path);
  try {
    db.prepare(
      'UPDATE iceberg_rest_authorization_audit SET event_json = ? ' +
        'WHERE event_id = ?',
    ).run('{', events[0].id);
  } finally {
    db.close();
  }
  await assert.rejects(
    audit.list({ catalogId, pageToken: '', pageSize: 10 }),
    hasCode('INTERNAL_ERROR'),
  );
});

test('SQLite role store upgrades and validates stored rows', async (t) => {
  const path = await database(t);
  const db = new DatabaseSync(path);
  try {
    db.exec(
      'CREATE TABLE iceberg_catalog_authorization_roles (' +
        'catalog_id TEXT NOT NULL, role_id TEXT NOT NULL, ' +
        'created_at_ms INTEGER NOT NULL, ' +
        'PRIMARY KEY (catalog_id, role_id));',
    );
    db.prepare(
      'INSERT INTO iceberg_catalog_authorization_roles VALUES (?, ?, ?)',
    ).run(catalogId, 'legacy-reader', 1234);
  } finally {
    db.close();
  }
  const store = await openStore(t, path);
  const upgraded = await store.getCatalogRole(catalogId, 'legacy-reader');
  assert.deepEqual(upgraded, {
    catalogId,
    id: 'legacy-reader',
    properties: {},
    createdAt: 1234,
    lastUpdatedAt: 1234,
    entityVersion: 1,
  });

  const corrupt = new DatabaseSync(path);
  try {
    corrupt.prepare(
      'UPDATE iceberg_catalog_authorization_roles SET properties_json = ? ' +
        'WHERE role_id = ?',
    ).run('{', 'legacy-reader');
  } finally {
    corrupt.close();
  }
  await assert.rejects(
    store.getCatalogRole(catalogId, 'legacy-reader'),
    hasCode('INTERNAL_ERROR'),
  );
  await assert.rejects(
    SQLiteRestAuthorizationStore.open(path, { busyTimeoutMs: -1 }),
    hasCode('INVALID_ARGUMENT'),
  );
  await assert.rejects(
    SQLiteRestAuthorizationAuditStore.open(path, { busyTimeoutMs: -1 }),
    hasCode('INVALID_ARGUMENT'),
  );
});
