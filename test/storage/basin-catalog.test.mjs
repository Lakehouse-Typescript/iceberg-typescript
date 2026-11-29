import assert from 'node:assert/strict';
import { connectBasinCatalog } from '../../dist/entrypoints/basin.js';
import { test } from 'node:test';
import {
  createMetadata,
  parseIcebergJson,
} from '../../dist/index.js';
import {
  catalogRoute,
  id,
  response,
  schema,
  storage,
  vendor,
} from './s3-file-io-fixture.mjs';

test(
  'Basin Catalog uses vended R2 credentials for Parquet appends and scans',
  async (t) => {
    const store = await storage(t);
    const location = 's3://warehouse/events';
    const metadata = createMetadata(location, schema, { formatVersion: 2 });
    const warehouse = 'cloudflare_warehouse';
    const catalogUri =
      'https://catalog.cloudflarestorage.com/account/warehouse';
    let metadataLocation = location + '/metadata/initial.metadata.json';
    let advertisedEndpoint = store.uri;
    let refreshes = 0;
    const expired = vendor(location + '/', 'expired', {
      's3.session-token-expires-at-ms': '1',
    });
    const catalog = await connectBasinCatalog({
      endpoint: catalogUri,
      warehouse,
      token: () => 'catalog-api-token',
      s3Endpoint: store.uri,
      async fetch(url, request) {
        assert.equal(url.origin, 'https://catalog.cloudflarestorage.com');
        assert.equal(request.redirect, 'error');
        assert.equal(
          request.headers.get('x-iceberg-access-delegation'),
          'vended-credentials',
        );
        const base = '/account/warehouse';
        if (url.pathname === base + catalogRoute + '/credentials') {
          assert.equal(
            request.headers.get('authorization'),
            'Bearer table-token',
          );
          refreshes++;
          return response({
            'storage-credentials': [
              vendor(location + '/', 'r2-key-' + refreshes),
            ],
          });
        }
        assert.equal(
          request.headers.get('authorization'),
          request.method === 'POST'
            ? 'Bearer table-token'
            : 'Bearer catalog-api-token',
        );
        if (url.pathname === base + '/v1/config') {
          assert.equal(url.searchParams.get('warehouse'), warehouse);
          return response({
            overrides: { 's3.remote-signing-enabled': 'true' },
          });
        }
        assert.equal(url.pathname, base + catalogRoute);
        if (request.method === 'POST') {
          const { updates } = parseIcebergJson(request.body);
          const { snapshot } = updates.find(
            (update) => update.action === 'add-snapshot',
          );
          metadata.snapshots.push(snapshot);
          metadata['last-sequence-number'] = snapshot['sequence-number'];
          metadata['current-snapshot-id'] = snapshot['snapshot-id'];
          metadata.refs = {
            main: { type: 'branch', 'snapshot-id': snapshot['snapshot-id'] },
          };
          metadataLocation = location + '/metadata/committed.metadata.json';
        }
        return response({
          metadata,
          'metadata-location': metadataLocation,
          'storage-credentials': [expired],
          config: { token: 'table-token', 's3.endpoint': advertisedEndpoint },
        });
      },
    });
    assert.equal(
      (await catalog.append(id, [{ id: 42n }])).metadataLocation,
      location + '/metadata/committed.metadata.json',
    );
    assert.ok(
      [...store.files.keys()].some((path) => path.endsWith('.parquet')),
    );
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(id, { planning: 'client' })),
      [{ id: 42n }],
    );
    assert.equal(refreshes, 2);
    assert.ok(store.requests.some(({ headers }) => headers.range));
    for (const { method, headers } of store.requests) {
      const access = method === 'PUT' ? 'r2-key-1' : 'r2-key-2';
      assert.ok(headers.authorization.includes('Credential=' + access + '/'));
      assert.match(headers.authorization, /\/auto\/s3\/aws4_request/);
      assert.equal(headers['x-amz-security-token'], access + '-token');
    }
    const orphan = {
      path: location + '/data/orphan.parquet',
      lastModifiedMs: 1,
    };
    assert.deepEqual(
      (await catalog.removeOrphanFiles(id, { inventory: [orphan] })).candidates,
      [orphan.path],
    );
    const requests = store.requests.length;
    await assert.rejects(
      catalog.removeOrphanFiles(id, { inventory: [orphan], dryRun: false }),
      /requires conditional deletion support/,
    );
    assert.equal(store.requests.length, requests);
    advertisedEndpoint = 'https://other-account.r2.cloudflarestorage.com';
    await assert.rejects(
      Array.fromAsync(catalog.scan(id, { planning: 'client' })),
      /requires a matching client endpoint/,
    );
    assert.equal(store.requests.length, requests);
  },
);

test(
  'Basin Catalog validates connection settings before sending a request',
  async () => {
    const options = {
      endpoint: 'https://catalog.cloudflarestorage.com/account/warehouse',
      warehouse: 'fixture',
      token: 'fixture-token',
      accountId: 'a'.repeat(32),
      fetch: () => assert.fail('unexpected catalog request'),
    };
    await assert.rejects(
      connectBasinCatalog({ ...options, warehouse: '' }),
      /warehouse is required/,
    );
    await assert.rejects(
      connectBasinCatalog({ ...options, token: '' }),
      /API token is required/,
    );
    await assert.rejects(
      connectBasinCatalog({ ...options, accountId: 'other.example/' }),
      /account ID or S3 endpoint is required/,
    );
    await assert.rejects(
      connectBasinCatalog({
        ...options,
        s3Endpoint: 'https://example.com',
      }),
      /Choose an R2 account ID or an S3 endpoint/,
    );
  },
);
