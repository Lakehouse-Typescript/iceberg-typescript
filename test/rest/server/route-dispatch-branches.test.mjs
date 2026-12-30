import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createIcebergRestHandler } from '../../../dist/entrypoints/server.js';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';

function request(path, method = 'GET', body) {
  return new Request('http://catalog.invalid/v1' + path, {
    method,
    ...(body !== undefined && {
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    }),
  });
}

test('routes namespace create, delete, and unknown-subresource cases', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-route-branches-'));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  const handler = createIcebergRestHandler(catalog, { authorize: () => true });

  const created = await handler(request('/namespaces', 'POST', {
    namespace: ['temporary'],
  }));
  assert.equal(created.status, 200);
  assert.ok((await created.json()).properties.location.endsWith(
    '/warehouse/temporary',
  ));

  const namespaces = await handler(request('/namespaces?pageSize=10'));
  assert.equal(namespaces.status, 200);
  const namespacePage = await namespaces.json();
  assert.deepEqual(namespacePage.namespaces, [['temporary']]);
  assert.equal(namespacePage['next-page-token'], null);

  assert.equal(
    (await handler(request('/namespaces/temporary', 'DELETE'))).status,
    204,
  );
  assert.equal(
    (await handler(request('/namespaces/temporary', 'DELETE'))).status,
    404,
  );
  assert.equal(
    (await handler(request('/namespaces/temporary/unsupported'))).status,
    404,
  );
});
