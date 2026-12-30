import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  authorizationCheckKeys,
  authorizationResourceKey,
  authorizationSubjectKey,
  copyAuthorizationResource,
  createIcebergRestRBACAuthorizer,
  decodeAuthorizationResourceKey,
  decodeAuthorizationSubjectKey,
  normalizeAuthorizationResource,
  validateIcebergRestGrant,
} from '../../../dist/catalog/server/authorization.js';

const request = () => new Request('https://catalog.invalid/v1/config');
const hasCode = (code) => (error) => error?.icebergCode === code;
const identifier = { namespace: ['team', 'events'], name: 'records' };

test('authorization subjects and resources have stable validated keys', () => {
  for (const subject of [
    { type: 'principal', id: 'user:1' },
    { type: 'role', id: 'analyst' },
    { type: 'catalog-role', id: 'warehouse-reader' },
  ]) {
    assert.deepEqual(
      decodeAuthorizationSubjectKey(authorizationSubjectKey(subject)),
      subject,
    );
  }

  for (const resource of [
    { type: 'catalog' },
    { type: 'namespace', namespace: ['team', 'events'] },
    { type: 'table', identifier },
    { type: 'view', identifier },
    { type: 'function', identifier },
  ]) {
    assert.deepEqual(copyAuthorizationResource(resource), resource);
    assert.deepEqual(
      decodeAuthorizationResourceKey(authorizationResourceKey(resource)),
      resource,
    );
  }
  assert.equal(authorizationResourceKey({ type: 'catalog' }), 'catalog');

  const source = { type: 'table', identifier: structuredClone(identifier) };
  const copied = copyAuthorizationResource(source);
  const normalized = normalizeAuthorizationResource(source);
  source.identifier.namespace.push('mutated');
  assert.deepEqual(copied, { type: 'table', identifier });
  assert.deepEqual(normalized, { type: 'table', identifier });

  for (const subjectKey of ['{', '[]', '["user", "x"]', '["role", ""]']) {
    assert.throws(
      () => decodeAuthorizationSubjectKey(subjectKey),
      hasCode('INTERNAL_ERROR'),
    );
  }
  for (const resourceKey of [
    'namespace:{',
    'namespace:[1]',
    'table:["only-name"]',
    'unknown:["team","table"]',
  ]) {
    assert.throws(
      () => decodeAuthorizationResourceKey(resourceKey),
      hasCode('INTERNAL_ERROR'),
    );
  }
  assert.throws(
    () => authorizationSubjectKey({ type: 'role', id: ' ' }),
    hasCode('INVALID_ARGUMENT'),
  );
  assert.throws(
    () => authorizationResourceKey({ type: 'namespace', namespace: [] }),
    hasCode('INVALID_ARGUMENT'),
  );
  assert.throws(
    () => authorizationResourceKey({
      type: 'table',
      identifier: { namespace: ['team'], name: '' },
    }),
    hasCode('INVALID_ARGUMENT'),
  );
  assert.throws(
    () => normalizeAuthorizationResource(null),
    hasCode('INVALID_ARGUMENT'),
  );
});

test('authorization checks expand subject, resource and action scopes', () => {
  const grant = {
    catalogId: 'warehouse-a',
    subject: { type: 'principal', id: 'user:1' },
    resource: { type: 'table', identifier },
    action: 'table.read.metadata',
  };
  assert.doesNotThrow(() => validateIcebergRestGrant(grant));
  assert.throws(
    () => validateIcebergRestGrant(null),
    hasCode('INVALID_ARGUMENT'),
  );
  assert.throws(
    () => validateIcebergRestGrant({ ...grant, catalogId: ' ' }),
    hasCode('INVALID_ARGUMENT'),
  );
  assert.throws(
    () => validateIcebergRestGrant({
      ...grant,
      subject: { type: 'unknown', id: 'x' },
    }),
    hasCode('INVALID_ARGUMENT'),
  );
  assert.throws(
    () => validateIcebergRestGrant({ ...grant, resource: null }),
    hasCode('INVALID_ARGUMENT'),
  );
  assert.throws(
    () => validateIcebergRestGrant({ ...grant, action: ' '.repeat(256) }),
    hasCode('INVALID_ARGUMENT'),
  );

  const check = {
    catalogId: 'warehouse-a',
    principal: { id: 'user:1', roles: ['analyst', 'analyst'] },
    catalogRoleIds: ['reader', 'reader'],
    resources: [
      { type: 'catalog' },
      { type: 'catalog' },
      { type: 'namespace', namespace: ['team'] },
    ],
    action: 'table.read.metadata',
  };
  assert.deepEqual(authorizationCheckKeys(check), {
    catalogId: 'warehouse-a',
    subjectKeys: [
      '["principal","user:1"]',
      '["role","analyst"]',
      '["catalog-role","reader"]',
    ],
    resourceKeys: ['catalog', 'namespace:["team"]'],
    actions: ['table.read.metadata', 'table.*', 'table.read.*', '*'],
  });

  const invalidChecks = [
    null,
    { ...check, catalogId: '' },
    { ...check, principal: null },
    { ...check, principal: { id: ' ', roles: [] } },
    { ...check, principal: { id: 'user', roles: [''] } },
    { ...check, action: '' },
    { ...check, action: 'a.b.c.d.e.f.g.h.i.j.k.l.m.n.o.p.q' },
    { ...check, resources: null },
    {
      ...check,
      resources: Array.from({ length: 257 }, () => ({ type: 'catalog' })),
    },
    { ...check, catalogRoleIds: [''] },
    {
      ...check,
      catalogRoleIds: Array.from({ length: 257 }, (_, i) => 'r' + i),
    },
    { ...check, catalogRoleIds: ['r'.repeat(257)] },
  ];
  for (const invalid of invalidChecks) {
    assert.throws(
      () => authorizationCheckKeys(invalid),
      hasCode('INVALID_ARGUMENT'),
    );
  }
});

test('RBAC resolves roles and audits decisions', async () => {
  const audit = [];
  const checks = [];
  const store = {
    async isAllowed(check) {
      checks.push(check);
      return check.action === 'view.read';
    },
  };
  const authorizer = createIcebergRestRBACAuthorizer({
    catalogId: 'warehouse-a',
    store,
    catalogRoleStore: {
      async resolveCatalogRoleIds(catalogId, roleIds) {
        assert.equal(catalogId, 'warehouse-a');
        assert.deepEqual(roleIds, ['analyst']);
        return ['view-reader'];
      },
    },
    auditStore: { async record(event) { audit.push(event); } },
    resolvePrincipal: async () => ({ id: 'user:1', roles: ['analyst'] }),
  });
  assert.deepEqual(await authorizer.resolvePrincipal(request()), {
    id: 'user:1', roles: ['analyst'],
  });
  const context = {
    request: request(),
    action: 'view.read',
    namespace: ['ignored'],
    identifier,
  };
  assert.equal(await authorizer(context), true);
  assert.equal(await authorizer({ ...context, action: 'view.write' }), false);
  assert.deepEqual(checks[0].resources, [
    { type: 'catalog' },
    { type: 'namespace', namespace: ['team'] },
    { type: 'namespace', namespace: ['team', 'events'] },
    { type: 'view', identifier },
  ]);
  assert.deepEqual(checks[0].catalogRoleIds, ['view-reader']);
  assert.deepEqual(audit.map((event) => event.outcome), ['allowed', 'denied']);
  assert.deepEqual(audit[0].principal, { id: 'user:1', roles: ['analyst'] });
  assert.equal(audit[0].catalogId, 'warehouse-a');

  const unauthorized = createIcebergRestRBACAuthorizer({
    catalogId: 'warehouse-a',
    store,
    resolvePrincipal: async () => undefined,
  });
  await assert.rejects(
    unauthorized({ request: request(), action: 'catalog.read' }),
    hasCode('AUTHENTICATION_FAILED'),
  );
  await assert.rejects(
    authorizer({
      request: request(),
      action: 'catalog.read',
      principal: { id: ' ', roles: [] },
    }),
    hasCode('AUTHENTICATION_FAILED'),
  );
  await assert.rejects(
    authorizer({
      request: request(), action: 'catalog.read',
      principal: { id: 'user:1', roles: Array(257).fill('too-many') },
    }),
    hasCode('AUTHENTICATION_FAILED'),
  );
  assert.throws(
    () => createIcebergRestRBACAuthorizer({
      catalogId: ' ', store, resolvePrincipal: async () => undefined,
    }),
    hasCode('INVALID_ARGUMENT'),
  );
});

test('RBAC shares catalog roles and audits store errors', async () => {
  const sharedCalls = [];
  const sharedStore = {
    async isAllowed() { assert.fail('shared role path should be used'); },
    async isAllowedWithCatalogRoles(check, identityRoleIds) {
      sharedCalls.push({ check, identityRoleIds });
      return true;
    },
  };
  const shared = createIcebergRestRBACAuthorizer({
    catalogId: 'warehouse-b',
    store: sharedStore,
    catalogRoleStore: sharedStore,
    resolvePrincipal: async () => undefined,
  });
  assert.equal(await shared({
    request: request(),
    action: 'table.read',
    principal: { id: 'user:2', roles: ['operator'] },
    namespace: ['team'],
  }), true);
  assert.deepEqual(sharedCalls[0].identityRoleIds, ['operator']);
  assert.equal(sharedCalls[0].check.catalogRoleIds, undefined);
  assert.deepEqual(sharedCalls[0].check.resources, [
    { type: 'catalog' }, { type: 'namespace', namespace: ['team'] },
  ]);

  const audit = [];
  const failed = createIcebergRestRBACAuthorizer({
    catalogId: 'warehouse-b',
    store: {
      async isAllowed() {
        throw new Error('authorization store unavailable');
      },
    },
    auditStore: { async record(event) { audit.push(event); } },
    resolvePrincipal: async () => ({ id: 'user:3' }),
  });
  await assert.rejects(
    failed({ request: request(), action: 'catalog.read' }),
    /authorization store unavailable/,
  );
  assert.equal(audit.length, 1);
  assert.equal(audit[0].outcome, 'error');
});
