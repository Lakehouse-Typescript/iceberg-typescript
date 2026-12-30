import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';
import { createIcebergRestWarehouseHandler } from
  '../../../dist/entrypoints/server.js';

const warehouse = {
  id: 'wh-main',
  projectId: 'project',
  name: 'main',
  status: 'active',
  storageLocation: 'file:///warehouse/',
  catalogName: 'main',
  createdAt: 1,
};

function request(path, method = 'GET', body, headers = {}) {
  return new Request('http://catalog.invalid/v1' + path, {
    method,
    headers: {
      ...(body !== undefined && { 'content-type': 'application/json' }),
      ...headers,
    },
    ...(body !== undefined && { body: JSON.stringify(body) }),
  });
}

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-warehouse-route-'));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  await catalog.createNamespace(['events']);
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });

  const registryCalls = [];
  const loaded = [];
  const optionCalls = [];
  const registry = {
    async resolveWarehouse(reference) {
      registryCalls.push(['resolve', reference]);
      return reference === undefined || reference === 'main'
        ? warehouse
        : undefined;
    },
    async getWarehouse(id) {
      registryCalls.push(['get', id]);
      if (id === warehouse.id) {
        return warehouse;
      }
      if (id === 'inactive') {
        return { ...warehouse, id, status: 'inactive' };
      }
      return undefined;
    },
  };
  const handler = createIcebergRestWarehouseHandler({
    registry,
    defaultWarehouse: 'main',
    loadCatalog(value) {
      loaded.push(value.id);
      return catalog;
    },
    serverOptions: {
      basePath: '/v1',
      authorize: () => false,
      issueOAuthToken: async (tokenRequest) => {
        assert.equal(tokenRequest.clientId, 'client');
        return { accessToken: 'issued', expiresIn: 60 };
      },
    },
    serverOptionsForWarehouse(value, incoming) {
      optionCalls.push([value.id, new URL(incoming.url).pathname]);
      return { authorize: () => true };
    },
  });
  return { handler, registryCalls, loaded, optionCalls };
}

test('resolves default and named warehouses and routes requests to each catalog',
  async (t) => {
    const { handler, registryCalls, loaded, optionCalls } = await fixture(t);
    const config = await handler(request('/config'));
    assert.equal(config.status, 200);
    assert.ok((await config.json()).defaults);
    assert.deepEqual(registryCalls[0], ['resolve', 'main']);

    const namedConfig = await handler(request('/config?warehouse=main'));
    assert.equal(namedConfig.status, 200);
    const namespaces = await handler(request('/wh-main/namespaces'));
    assert.deepEqual((await namespaces.json()).namespaces, [['events']]);
    assert.deepEqual(loaded, ['wh-main', 'wh-main', 'wh-main']);
    assert.equal(optionCalls.length, 3);
    assert.equal(optionCalls[2][1], '/v1/wh-main/namespaces');
  },
);

test('rejects unknown, inactive, malformed, and out-of-base warehouse paths',
  async (t) => {
    const { handler, loaded } = await fixture(t);
    assert.equal((await handler(request('/missing/namespaces'))).status, 404);
    assert.equal((await handler(request('/inactive/namespaces'))).status, 404);
    assert.equal((await handler(request('/config?warehouse=unknown'))).status,
      404);
    assert.equal(
      (await handler(request('/config?warehouse=main&warehouse=main'))).status,
      400,
    );
    assert.equal((await handler(request('/wh-main/%ZZ'))).status, 400);
    assert.equal((await handler(new Request(
      'http://catalog.invalid/outside/config',
    ))).status, 404);
    assert.equal((await handler(request('/'))).status, 404);
    assert.deepEqual(loaded, []);
  },
);

test('issues OAuth tokens before resolving a warehouse and validates options',
  async (t) => {
    const { handler, registryCalls, loaded } = await fixture(t);
    const token = await handler(new Request(
      'http://catalog.invalid/v1/oauth/tokens',
      {
        method: 'POST',
        headers: {
          authorization: 'Basic ' +
            Buffer.from('client:secret').toString('base64'),
          'content-type': 'application/x-www-form-urlencoded',
        },
        body: 'grant_type=client_credentials',
      },
    ));
    assert.equal(token.status, 200);
    assert.equal((await token.json()).access_token, 'issued');
    assert.deepEqual(registryCalls, []);
    assert.deepEqual(loaded, []);

    assert.throws(
      () => createIcebergRestWarehouseHandler({ registry: undefined }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  },
);
