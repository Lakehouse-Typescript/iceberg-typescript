import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createIcebergRestHandler } from '../../dist/entrypoints/server.js';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function request(path, method = 'GET', body) {
  return new Request('http://catalog.invalid/v1' + path, {
    method,
    ...(body !== undefined && {
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    }),
  });
}

test('serves namespace, table, staged-create, and function routes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-routes-'));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  const handler = createIcebergRestHandler(catalog, {
    authorize: () => true,
    issueOAuthToken: async (context) => {
      assert.equal(context.clientId, 'client');
      assert.equal(context.clientSecret, 'secret');
      assert.equal(context.scope, 'read write');
      return { accessToken: 'issued', expiresIn: 60, scope: context.scope };
    },
  });

  const config = await handler(request('/config'));
  assert.equal(config.status, 200);
  assert.ok((await config.json()).defaults);

  const createdNamespace = await handler(request('/namespaces', 'POST', {
    namespace: ['events'],
    properties: { owner: 'analytics' },
  }));
  assert.equal(createdNamespace.status, 200);
  assert.deepEqual((await createdNamespace.json()).namespace, ['events']);
  const namespaceList = await handler(request('/namespaces'));
  assert.deepEqual((await namespaceList.json()).namespaces, [['events']]);
  const namespace = await handler(request('/namespaces/events'));
  assert.deepEqual((await namespace.json()).properties, {
    location: new URL('file://' + join(root, 'warehouse', 'events')).href,
    owner: 'analytics',
  });
  assert.equal((await handler(request('/namespaces/events', 'HEAD'))).status,
    204);

  const updatedNamespace = await handler(request(
    '/namespaces/events/properties', 'POST', {
      updates: { team: 'warehouse' },
      removals: ['owner'],
    },
  ));
  assert.equal(updatedNamespace.status, 200);
  const namespaceChanges = await updatedNamespace.json();
  assert.deepEqual(namespaceChanges.updated, ['team']);
  assert.deepEqual(namespaceChanges.removed, ['owner']);

  const createdTable = await handler(request('/namespaces/events/tables',
    'POST', { name: 'records', schema }));
  assert.equal(createdTable.status, 200);
  const tableBody = await createdTable.json();
  const identifier = { namespace: ['events'], name: 'records' };
  const tableList = await handler(request('/namespaces/events/tables'));
  assert.deepEqual((await tableList.json()).identifiers, [identifier]);
  const loaded = await handler(request('/namespaces/events/tables/records'));
  assert.equal((await loaded.json()).metadata['table-uuid'],
    tableBody.metadata['table-uuid']);
  assert.equal((await handler(request(
    '/namespaces/events/tables/records', 'HEAD',
  ))).status, 204);

  const committed = await handler(request(
    '/namespaces/events/tables/records', 'POST', {
      requirements: [{
        type: 'assert-table-uuid',
        uuid: tableBody.metadata['table-uuid'],
      }],
      updates: [{
        action: 'set-properties',
        updates: { owner: 'rest' },
      }],
    },
  ));
  assert.equal(committed.status, 200);
  const committedBody = await committed.json();
  assert.equal(committedBody.metadata.properties.owner, 'rest');

  const transaction = await handler(request('/transactions/commit', 'POST', {
    'table-changes': [{
      identifier,
      requirements: [{
        type: 'assert-table-uuid',
        uuid: tableBody.metadata['table-uuid'],
      }],
      updates: [{
        action: 'set-properties',
        updates: { transaction: 'committed' },
      }],
    }],
  }));
  assert.equal(transaction.status, 204);
  const afterTransaction = await handler(request(
    '/namespaces/events/tables/records',
  ));
  assert.equal((await afterTransaction.json()).metadata.properties.transaction,
    'committed');

  const renamed = await handler(request('/tables/rename', 'POST', {
    source: identifier,
    destination: { namespace: ['events'], name: 'renamed' },
  }));
  assert.equal(renamed.status, 204);
  assert.equal((await handler(request(
    '/namespaces/events/tables/renamed', 'GET',
  ))).status, 200);

  const unregistered = await handler(request(
    '/namespaces/events/tables/renamed/unregister', 'POST',
  ));
  assert.equal(unregistered.status, 200);
  const unregisteredBody = await unregistered.json();
  const registered = await handler(request('/namespaces/events/register',
    'POST', {
      name: 'registered',
      'metadata-location': unregisteredBody['metadata-location'],
    }));
  assert.equal(registered.status, 200);
  assert.equal((await handler(request(
    '/namespaces/events/tables/registered?purgeRequested=invalid', 'DELETE',
  ))).status, 400);
  assert.equal((await handler(request(
    '/namespaces/events/tables/registered?purgeRequested=true', 'DELETE',
  ))).status, 204);

  const staged = await handler(request('/namespaces/events/tables', 'POST', {
    name: 'staged',
    schema,
    'stage-create': true,
  }));
  assert.equal(staged.status, 200);
  assert.ok((await staged.json()).metadata.location);

  const functions = await handler(request('/namespaces/events/functions'));
  assert.equal(functions.status, 200);
  assert.deepEqual((await functions.json()).identifiers, []);

  const invalidParent = await handler(request('/namespaces?parent=events%1F'));
  assert.equal(invalidParent.status, 400);
  const unknownTableAction = await handler(request(
    '/namespaces/events/tables/renamed/oops',
  ));
  assert.equal(unknownTableAction.status, 404);
  assert.equal((await handler(request('/namespaces/events', 'PUT'))).status,
    404);

  const tokenResponse = await handler(new Request(
    'http://catalog.invalid/v1/oauth/tokens',
    {
      method: 'POST',
      headers: {
        authorization: 'Basic ' +
          Buffer.from('client:secret').toString('base64'),
        'content-type': 'application/x-www-form-urlencoded',
      },
      body: 'grant_type=client_credentials&scope=read+write',
    },
  ));
  assert.equal(tokenResponse.status, 200);
  assert.deepEqual(await tokenResponse.json(), {
    access_token: 'issued',
    token_type: 'bearer',
    expires_in: 60,
    scope: 'read write',
  });
});

test('gates SQL execution and passes table read restrictions to its executor', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-sql-'));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  const restrictions = {
    rowFilter: { type: 'expression', value: 'tenant_id = 7' },
  };
  let executions = 0;
  const denied = createIcebergRestHandler(catalog, {
    authorize: () => true,
    loadTableEnrichment: () => ({ readRestrictions: restrictions }),
    executeSql: () => {
      executions++;
      return { rows: [] };
    },
  });
  const deniedConfig = await denied(request('/config'));
  assert.equal(
    (await deniedConfig.json()).endpoints.includes('POST /v1/sql'),
    false,
  );
  const deniedResponse = await denied(request('/sql', 'POST', {
    sql: 'SELECT * FROM events.orders',
  }));
  assert.equal(deniedResponse.status, 403);
  assert.equal(executions, 0);

  let received;
  const allowed = createIcebergRestHandler(catalog, {
    authorize: () => true,
    loadTableEnrichment: () => ({ readRestrictions: restrictions }),
    executeSqlEnforcesReadRestrictions: true,
    executeSql: async ({ loadReadRestrictions }) => {
      received = await loadReadRestrictions({
        identifier: { namespace: ['events'], name: 'orders' },
        metadata: {},
      });
      return { rows: [] };
    },
  });
  const allowedConfig = await allowed(request('/config'));
  assert.equal(
    (await allowedConfig.json()).endpoints.includes('POST /v1/sql'),
    true,
  );
  const allowedResponse = await allowed(request('/sql', 'POST', {
    sql: 'SELECT * FROM events.orders',
  }));
  assert.equal(allowedResponse.status, 200);
  assert.deepEqual(received, restrictions);
});

test('serves view registration, reads, commits, and deletion routes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-views-'));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  catalog.createNamespace(['analytics']);
  const handler = createIcebergRestHandler(catalog, { authorize: () => true });
  const viewDefinition = {
    name: 'summary',
    schema,
    'view-version': {
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT id FROM events',
      }],
      'default-namespace': ['analytics'],
      summary: {},
    },
  };
  const created = await handler(request(
    '/namespaces/analytics/views', 'POST', viewDefinition,
  ));
  assert.equal(created.status, 200);
  const createdBody = await created.json();
  const list = await handler(request('/namespaces/analytics/views'));
  assert.deepEqual((await list.json()).identifiers, [{
    namespace: ['analytics'],
    name: 'summary',
  }]);
  const detailPath = '/namespaces/analytics/views/summary';
  assert.equal((await handler(request(detailPath, 'GET'))).status, 200);
  assert.equal((await handler(request(detailPath, 'HEAD'))).status, 204);

  const committed = await handler(request(detailPath, 'POST', {
    requirements: [{
      type: 'assert-view-uuid',
      uuid: createdBody.metadata['view-uuid'],
    }],
    updates: [{
      action: 'set-properties',
      updates: { owner: 'analytics' },
    }],
  }));
  assert.equal(committed.status, 200);
  assert.equal((await committed.json()).metadata.properties.owner,
    'analytics');

  const registered = await handler(request(
    '/namespaces/analytics/register-view', 'POST', {
      name: 'registered',
      'metadata-location': createdBody['metadata-location'],
    }));
  assert.equal(registered.status, 200);
  assert.equal((await registered.json()).metadata['view-uuid'],
    createdBody.metadata['view-uuid']);
  assert.equal((await handler(request(detailPath, 'DELETE'))).status, 204);
});
