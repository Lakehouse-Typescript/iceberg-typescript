import assert from 'node:assert/strict';
import { test } from 'node:test';
import { routeGrantManagement } from
  '../../dist/catalog/server/management/grants.js';

function fixture(options = {}) {
  const calls = { actions: [], authorization: [], queries: [], roles: [] };
  const grantStore = {
    async listResource(query) {
      calls.queries.push(query);
      return { grants: [], nextPageToken: null };
    },
    async apply(changes) {
      calls.applied = changes;
    },
  };
  const catalogRoleStore = {
    async getCatalogRole(catalogId, roleId) {
      calls.roles.push([catalogId, roleId]);
      return options.missingRole ? undefined : { catalogId, id: roleId };
    },
  };

  return {
    calls,
    async route(path, routeOptions = {}) {
      const method = routeOptions.method ?? 'GET';
      const headers = new Headers();
      const init = { method, headers };
      if (routeOptions.body !== undefined) {
        headers.set('content-type', 'application/json');
        init.body = JSON.stringify(routeOptions.body);
      }
      const request = new Request('http://catalog.invalid' + path, init);
      return routeGrantManagement(
        {
          ...(options.withoutGrantStore ? {} : { grantStore }),
          ...(options.withoutRoleStore ? {} : { catalogRoleStore }),
        },
        request,
        method,
        routeOptions.parts ?? ['catalog', 'main', 'grants'],
        4096,
        async (_request, action, catalogId, resource, grants) => {
          calls.authorization.push({ action, catalogId, resource, grants });
        },
        (action) => calls.actions.push(action),
      );
    },
  };
}

function grant(subject, resource, action = 'table.read') {
  return { subject, resource, action };
}

async function rejectsRoute(route, path, method, body, icebergCode) {
  await assert.rejects(route(path, { method, body }), { icebergCode });
}

test('lists catalog and object grant resource pages', async () => {
  const value = fixture();
  for (const [path, resource] of [
    ['/catalog/main/grants', { type: 'catalog' }],
    [
      '/catalog/main/grants?resourceType=namespace&namespace=events' +
        '&namespace=web&pageToken=next&pageSize=12',
      { type: 'namespace', namespace: ['events', 'web'] },
    ],
    [
      '/catalog/main/grants?resourceType=table&namespace=events&name=orders',
      {
        type: 'table',
        identifier: { namespace: ['events'], name: 'orders' },
      },
    ],
    [
      '/catalog/main/grants?resourceType=view&namespace=events&name=summary',
      {
        type: 'view',
        identifier: { namespace: ['events'], name: 'summary' },
      },
    ],
    [
      '/catalog/main/grants?resourceType=function&namespace=events&name=rank',
      {
        type: 'function',
        identifier: { namespace: ['events'], name: 'rank' },
      },
    ],
  ]) {
    const response = await value.route(path);
    assert.equal(response.status, 200);
    assert.deepEqual((await response.json()).grants, []);
    assert.deepEqual(value.calls.queries.at(-1).resource, resource);
    assert.equal(value.calls.queries.at(-1).pageSize,
      path.includes('pageSize') ? 12 : 100);
  }
  assert.deepEqual(value.calls.queries[0], {
    catalogId: 'main',
    resource: { type: 'catalog' },
    pageToken: '',
    pageSize: 100,
  });
  assert.equal(value.calls.queries[1].pageToken, 'next');
});

test('returns undefined for paths outside grant management routes', async () => {
  const value = fixture();
  assert.equal(await value.route('/catalog/main/grants', {
    parts: ['catalog', 'main', 'roles'],
  }), undefined);
  assert.equal(await value.route('/catalog/main/grants', {
    method: 'PUT',
  }), undefined);
  assert.deepEqual(value.calls.actions, []);
});

test('rejects invalid grant resource filters and page sizes', async () => {
  const value = fixture();
  for (const path of [
    '/catalog/main/grants?resourceType=catalog&resourceType=view',
    '/catalog/main/grants?resourceType=catalog&namespace=events',
    '/catalog/main/grants?name=orders',
    '/catalog/main/grants?resourceType=namespace',
    '/catalog/main/grants?resourceType=namespace&namespace=%20',
    '/catalog/main/grants?resourceType=table&namespace=events',
    '/catalog/main/grants?resourceType=table&name=orders',
    '/catalog/main/grants?resourceType=table&namespace=events&name=a&name=b',
    '/catalog/main/grants?resourceType=unknown',
    '/catalog/main/grants?pageSize=-1',
  ]) {
    await assert.rejects(value.route(path), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
});

test('applies grants for each subject and resource type', async () => {
  const value = fixture();
  const writes = [
    grant({ type: 'principal', id: 'user03' }, { type: 'catalog' }),
    grant(
      { type: 'role', id: 'reader' },
      { type: 'namespace', namespace: ['events'] },
    ),
    grant(
      { type: 'catalog-role', id: 'analyst' },
      {
        type: 'table',
        identifier: { namespace: ['events'], name: 'orders' },
      },
    ),
    grant(
      { type: 'catalog-role', id: 'analyst' },
      {
        type: 'view',
        identifier: { namespace: ['events'], name: 'summary' },
      },
      'view.read',
    ),
    grant(
      { type: 'catalog-role', id: 'analyst' },
      {
        type: 'function',
        identifier: { namespace: ['events'], name: 'rank' },
      },
      'function.execute',
    ),
  ];
  const response = await value.route('/catalog/main/grants', {
    method: 'POST',
    body: { writes, deletes: [] },
  });

  assert.equal(response.status, 204);
  assert.equal(value.calls.applied.catalogId, 'main');
  assert.equal(value.calls.applied.writes.length, writes.length);
  assert.deepEqual(value.calls.roles, [['main', 'analyst']]);
  assert.equal(value.calls.authorization[0].action, 'grant.apply');
  assert.equal(value.calls.authorization[0].grants.length, writes.length);
  assert.deepEqual(value.calls.actions, ['grant.apply']);
});

test('handles empty changes and rejects malformed grant bodies', async () => {
  const empty = fixture();
  const response = await empty.route('/catalog/main/grants', {
    method: 'POST',
    body: {},
  });
  assert.equal(response.status, 204);
  assert.deepEqual(empty.calls.applied, {
    catalogId: 'main',
    writes: [],
    deletes: [],
  });

  const value = fixture();
  await rejectsRoute(value.route, '/catalog/main/grants', 'POST', {
    writes: 'invalid',
  }, 'INVALID_ARGUMENT');
  await rejectsRoute(value.route, '/catalog/main/grants', 'POST', {
    writes: [null],
  }, 'INVALID_ARGUMENT');
  await rejectsRoute(value.route, '/catalog/main/grants', 'POST', {
    writes: [grant({ type: 'unknown', id: 'user03' }, { type: 'catalog' })],
  }, 'INVALID_ARGUMENT');
  await rejectsRoute(value.route, '/catalog/main/grants', 'POST', {
    writes: [grant(
      { type: 'principal', id: 'user03' },
      { type: 'namespace', namespace: 'events' },
    )],
  }, 'INVALID_ARGUMENT');
  await rejectsRoute(value.route, '/catalog/main/grants', 'POST', {
    writes: [grant(
      { type: 'principal', id: 'user03' },
      { type: 'namespace', namespace: ['events', 1] },
    )],
  }, 'INVALID_ARGUMENT');
  await rejectsRoute(value.route, '/catalog/main/grants', 'POST', {
    writes: [grant(
      { type: 'principal', id: 'user03' },
      { type: 'function', identifier: { namespace: ['events'] } },
    )],
  }, 'INVALID_ARGUMENT');
  await rejectsRoute(value.route, '/catalog/main/grants', 'POST', {
    writes: [grant(
      { type: 'principal', id: 'user03' },
      { type: 'unknown' },
    )],
  }, 'INVALID_ARGUMENT');
});

test('requires configured and existing catalog roles for role grants', async () => {
  const roleGrant = grant(
    { type: 'catalog-role', id: 'missing' },
    { type: 'catalog' },
  );
  const noStore = fixture({ withoutRoleStore: true });
  await rejectsRoute(noStore.route, '/catalog/main/grants', 'POST', {
    writes: [roleGrant],
  }, 'UNSUPPORTED_FEATURE');

  const missing = fixture({ missingRole: true });
  await rejectsRoute(missing.route, '/catalog/main/grants', 'POST', {
    writes: [roleGrant],
  }, 'CATALOG_NOT_FOUND');

  const noGrantStore = fixture({ withoutGrantStore: true });
  await rejectsRoute(noGrantStore.route, '/catalog/main/grants', 'GET',
    undefined, 'UNSUPPORTED_FEATURE');
});
