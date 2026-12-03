import assert from 'node:assert/strict';
import { test } from 'node:test';
import { routeDeletedTabularManagement } from
  '../../dist/catalog/server/management/deleted-tabulars.js';

const warehouseId = 'warehouse-1';
const deleted = {
  id: 'deleted-1',
  type: 'table',
  identifier: { namespace: ['events'], name: 'old-orders' },
  deletedAt: 1,
  expiresAt: 2,
};

function fixture({ catalog = {}, missingWarehouse = false } = {}) {
  const calls = { actions: [], requests: [] };
  const options = {
    registry: {
      async getWarehouse(id) {
        return missingWarehouse ? undefined : {
          id,
          projectId: 'project-1',
          name: 'warehouse',
          catalogName: id,
        };
      },
    },
    loadWarehouseCatalog: async () => catalog,
    async authorize(context) {
      calls.requests.push(context.action);
      return true;
    },
  };
  const actionState = { value: 'none' };

  return {
    calls,
    async route(path, method = 'GET', body) {
      const headers = new Headers();
      const init = { method, headers };
      if (body !== undefined) {
        headers.set('content-type', 'application/json');
        init.body = JSON.stringify(body);
      }
      const request = new Request('http://catalog.invalid' + path, init);
      const parts = new URL(request.url).pathname.split('/').filter(Boolean);
      const response = await routeDeletedTabularManagement(
        options, request, method, parts, 4096, actionState,
      );
      calls.actions.push(actionState.value);
      return response;
    },
  };
}

async function rejects(route, path, method, body, icebergCode) {
  await assert.rejects(route(path, method, body), { icebergCode });
}

test('lists deleted objects with default and explicit page settings', async () => {
  const queries = [];
  const value = fixture({
    catalog: {
      async listDeletedTabularsPage(query) {
        queries.push(query);
        return { values: [deleted], nextPageToken: 'next' };
      },
    },
  });

  const defaultPage = await value.route(
    `/warehouse/${warehouseId}/deleted-tabulars`,
  );
  const defaultJson = await defaultPage.json();
  assert.equal(defaultJson['deleted-tabulars'][0]['deleted-id'], deleted.id);
  assert.equal(defaultJson['deleted-tabulars'][0]['warehouse-id'], warehouseId);
  assert.deepEqual(queries[0], {
    catalogName: warehouseId,
    pageToken: '',
    pageSize: 100,
  });

  await value.route(
    `/warehouse/${warehouseId}/deleted-tabulars?pageSize=6&pageToken=cursor`,
  );
  assert.deepEqual(queries[1], {
    catalogName: warehouseId,
    pageToken: 'cursor',
    pageSize: 6,
  });

  for (const pageSize of ['0', '1001', 'not-a-number']) {
    await rejects(value.route,
      `/warehouse/${warehouseId}/deleted-tabulars?pageSize=${pageSize}`,
      'GET', undefined, 'INVALID_ARGUMENT');
  }
});

test('restores deleted objects and reports unavailable or missing entries',
  async () => {
    const restored = [];
    const retained = {
      ...deleted,
      location: 's3://warehouse/events/old-orders',
      metadataLocation:
        's3://warehouse/events/old-orders/metadata/v1.json',
    };
    const value = fixture({
      catalog: {
        warehouse: 's3://warehouse',
        async loadNamespace() {
          return { location: 's3://warehouse/events' };
        },
        async listDeletedTabularsPage() {
          return { values: [retained], nextPageToken: null };
        },
        async restoreDeletedTabular(id) {
          restored.push(id);
          return true;
        },
      },
    });
    assert.equal((await value.route(
      `/warehouse/${warehouseId}/deleted-tabulars/${deleted.id}/undrop`,
      'POST',
    )).status, 204);
    assert.deepEqual(restored, [deleted.id]);

    const missing = fixture({
      catalog: {
        warehouse: 's3://warehouse',
        async loadNamespace() {
          return { location: 's3://warehouse/events' };
        },
        async listDeletedTabularsPage() {
          return { values: [retained], nextPageToken: null };
        },
        async restoreDeletedTabular() { return false; },
      },
    });
    await rejects(missing.route,
      `/warehouse/${warehouseId}/deleted-tabulars/${deleted.id}/undrop`,
      'POST', undefined, 'CATALOG_NOT_FOUND');

    const unsupported = fixture();
    await rejects(unsupported.route,
      `/warehouse/${warehouseId}/deleted-tabulars/${deleted.id}/undrop`,
      'POST', undefined, 'UNSUPPORTED_FEATURE');
  });

test('purges expired objects with a default or explicit batch limit', async () => {
  const limits = [];
  const value = fixture({
    catalog: {
      async purgeExpiredDeletedTabulars(limit) {
        limits.push(limit);
        return { purged: limit, failed: 0 };
      },
    },
  });
  const path = `/warehouse/${warehouseId}/deleted-tabulars/purge-expired`;

  assert.deepEqual(await (await value.route(path, 'POST', {})).json(), {
    purged: 100,
    failed: 0,
  });
  await value.route(path, 'POST', { limit: 25 });
  assert.deepEqual(limits, [100, 25]);

  for (const limit of [0, 1001, 'not-a-number']) {
    await rejects(value.route, path, 'POST', { limit }, 'INVALID_ARGUMENT');
  }

  const unsupported = fixture();
  await rejects(unsupported.route, path, 'POST', {}, 'UNSUPPORTED_FEATURE');
});

test('returns undefined outside deleted object routes and handles missing stores',
  async () => {
    const value = fixture();
    assert.equal(await value.route(
      '/project/main/deleted-tabulars',
    ), undefined);
    assert.equal(await value.route(
      `/warehouse/${warehouseId}/deleted-tabulars`, 'POST',
    ), undefined);

    const unavailable = fixture();
    await rejects(unavailable.route,
      `/warehouse/${warehouseId}/deleted-tabulars`, 'GET', undefined,
      'UNSUPPORTED_FEATURE');
    const missing = fixture({ missingWarehouse: true });
    await rejects(missing.route,
      `/warehouse/${warehouseId}/deleted-tabulars`, 'GET', undefined,
      'CATALOG_NOT_FOUND');
  });
