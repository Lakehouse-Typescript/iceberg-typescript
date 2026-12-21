import assert from 'node:assert/strict';
import { test } from 'node:test';
import { UnityCatalog } from '../../dist/entrypoints/unity-catalog.js';

const credentials = {
  async authHeaders() {
    return [{ key: 'Authorization', value: 'Bearer sdk-token' }];
  },
};

test('Unity Catalog connects to the workspace Iceberg REST endpoint', async () => {
  const requests = [];
  await UnityCatalog.connect({
    workspaceUrl: 'https://workspace.example',
    catalog: 'analytics',
    credentials,
    async fetch(input, init) {
      requests.push({
        url: new URL(input),
        headers: new Headers(init.headers),
      });
      return Response.json({});
    },
  });

  assert.equal(
    requests[0].url.pathname,
    '/api/2.1/unity-catalog/iceberg-rest/v1/config',
  );
  assert.equal(requests[0].url.searchParams.get('warehouse'), 'analytics');
  assert.equal(requests[0].headers.get('authorization'), 'Bearer sdk-token');
});

test('Unity Catalog asks the SDK credential provider for each request', async () => {
  let tokenNumber = 0;
  let requestNumber = 0;
  const catalog = await UnityCatalog.connect({
    workspaceUrl: 'https://workspace.example',
    catalog: 'analytics',
    credentials: {
      async authHeaders() {
        tokenNumber += 1;
        return [{
          key: 'Authorization',
          value: `Bearer sdk-token-${tokenNumber}`,
        }];
      },
    },
    async fetch(_input, init) {
      requestNumber += 1;
      assert.equal(
        new Headers(init.headers).get('authorization'),
        `Bearer sdk-token-${requestNumber}`,
      );
      return Response.json({});
    },
  });
  await catalog.listNamespaces();

  assert.equal(tokenNumber, 2);
  assert.equal(requestNumber, 2);
});

test('Unity Catalog requires credentials with an Authorization header', async () => {
  await assert.rejects(
    UnityCatalog.connect({
      workspaceUrl: 'https://workspace.example',
      catalog: 'analytics',
      credentials: { async authHeaders() { return []; } },
      async fetch() {
        return Response.json({});
      },
    }),
    {
      icebergCode: 'AUTHENTICATION_FAILED',
      message: /did not provide an Authorization header/,
    },
  );
});

test('Unity Catalog validates its catalog name before connecting', () => {
  assert.throws(
    () => UnityCatalog.connect({
      workspaceUrl: 'https://workspace.example',
      catalog: ' ',
      credentials,
      async fetch() {
        return Response.json({});
      },
    }),
    {
      icebergCode: 'INVALID_ARGUMENT',
      message: /needs a catalog name/,
    },
  );
});
