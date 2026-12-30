import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from '../../../dist/index.js';
import {
  createRestServerContext,
} from '../../../dist/catalog/server/rest/transport/protocol.js';
import {
  loadTableStorageCredentials,
  matchesIfNoneMatch,
  parseStorageDelegationHeader,
  storageCredentialRefreshEndpoint,
  tableEtag,
  withStorageCredentialRefreshEndpoint,
} from '../../../dist/entrypoints/server.js';
import {
  authorizeVendedCredentialAccess,
  loadVendedCredentials,
  tableJsonResponse,
} from '../../../dist/catalog/server/rest/table/response.js';

const identifier = { namespace: ['db'], name: 'events' };
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const metadata = createMetadata('file:///warehouse/db/events', schema);
const credential = {
  prefix: 's3://bucket/table',
  config: {
    's3.session-token': 'session',
    's3.access-key-id': 'access',
  },
};

function request(path = '/v1/namespaces/db/tables/events', options = {}) {
  return new Request(`http://catalog.invalid${path}`, options);
}

function context(options = {}) {
  return createRestServerContext(
    { warehouse: '/warehouse' },
    { allowUnauthenticated: true, ...options },
  );
}

test('canonical ETags ignore object and query parameter ordering', () => {
  const left = tableEtag(
    new URL('file:///warehouse/db/events'),
    new URL('https://catalog.invalid/table?z=2&a=z&a=1'),
    { config: { z: { b: [1, { y: true, x: null }], a: 'first' } } },
  );
  const reordered = tableEtag(
    'file:///warehouse/db/events',
    new URL('https://catalog.invalid/table?a=1&z=2&a=z'),
    { config: { z: { b: [1, { x: null, y: true }], a: 'first' } } },
  );
  assert.equal(left, reordered);
  assert.notEqual(left, tableEtag(
    'file:///warehouse/db/other',
    new URL('https://catalog.invalid/table?a=1&z=2&a=z'),
    { config: { z: { b: [1, { x: null, y: true }], a: 'first' } } },
  ));
});

test('matches strong, weak, wildcard, and quoted ETags', () => {
  assert.equal(matchesIfNoneMatch(null, '"tag"'), false);
  assert.equal(matchesIfNoneMatch(undefined, '"tag"'), false);
  assert.equal(matchesIfNoneMatch('*', '"tag"'), true);
  assert.equal(matchesIfNoneMatch('"other", W/"tag"', '"tag"'), true);
  assert.equal(matchesIfNoneMatch('"tag,part", "other"', '"tag,part"'), true);
  assert.equal(matchesIfNoneMatch('W/"other"', '"tag"'), false);
});

test('builds and validates credential refresh endpoints', () => {
  assert.equal(
    storageCredentialRefreshEndpoint({
      namespace: ['team blue', 'db'],
      name: 'table/one',
    }),
    '/v1/namespaces/team%20blue%1Fdb/tables/table%2Fone/credentials',
  );
  assert.equal(
    storageCredentialRefreshEndpoint(identifier, {
      basePath: '//catalog/v1/',
      prefixSegments: ['team', 'iceberg'],
      namespaceSeparator: '.',
    }),
    '/catalog/v1/team/iceberg/namespaces/db/tables/events/credentials',
  );
  assert.equal(
    storageCredentialRefreshEndpoint(identifier, { prefix: 'tenant' }),
    '/v1/tenant/namespaces/db/tables/events/credentials',
  );

  for (const options of [
    { basePath: '/' },
    { basePath: '/catalog/../v1' },
    { prefixSegments: ['team', ''] },
    { prefixSegments: ['..'] },
    { namespaceSeparator: '/' },
    { namespaceSeparator: '::' },
  ]) {
    assert.throws(() => storageCredentialRefreshEndpoint(identifier, options), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
});

test('parses delegation header forms and advertises matching credential endpoints', () => {
  assert.deepEqual(parseStorageDelegationHeader(
    ' VENDED-CREDENTIALS, remote-signing ',
  ), { none: false, vended: true, remoteSigning: true });
  assert.deepEqual(parseStorageDelegationHeader([
    'none',
    'vended-credentials',
  ]), {
    none: true,
    vended: true,
    remoteSigning: false,
  });
  assert.deepEqual(parseStorageDelegationHeader(undefined), {
    none: false,
    vended: false,
    remoteSigning: false,
  });

  const unchanged = {};
  assert.equal(
    withStorageCredentialRefreshEndpoint(unchanged, [], '/credentials'),
    unchanged,
  );
  assert.deepEqual(
    withStorageCredentialRefreshEndpoint({}, [
      credential,
      { prefix: 'gcs://bucket', config: { 'gcs.oauth2.token': 'token' } },
      {
        prefix: 'abfs://container',
        config: { 'adls.sas-token.account': 'sas' },
      },
    ], '/credentials'),
    {
      config: {
        'client.refresh-credentials-endpoint': '/credentials',
        's3.client.refresh-credentials-endpoint': '/credentials',
        'gcs.oauth2.refresh-credentials-endpoint': '/credentials',
        'adls.refresh-credentials-endpoint': '/credentials',
      },
    },
  );
  assert.deepEqual(
    withStorageCredentialRefreshEndpoint({}, [], '/credentials', {}, true),
    { config: { 'client.refresh-credentials-endpoint': '/credentials' } },
  );
  const existing = {
    config: { 'client.refresh-credentials-endpoint': '/custom' },
  };
  assert.deepEqual(
    withStorageCredentialRefreshEndpoint(
      existing,
      [credential],
      '/credentials',
      { 's3.client.refresh-credentials-endpoint': '/default' },
    ),
    {
      config: {
        'client.refresh-credentials-endpoint': '/custom',
      },
    },
  );
});

test('loads and validates storage credential results', async () => {
  const vendorContext = {
    request: request(),
    identifier,
    metadata,
    access: 'read-only',
  };
  assert.deepEqual(
    await loadTableStorageCredentials(undefined, vendorContext),
    [],
  );
  let received;
  assert.deepEqual(await loadTableStorageCredentials(async (value) => {
    received = value;
    return [credential];
  }, vendorContext), [credential]);
  assert.equal(received, vendorContext);
  await assert.rejects(loadTableStorageCredentials(
    async () => [{ prefix: '', config: {} }],
    vendorContext,
  ), { icebergCode: 'INVALID_RESPONSE' });
});

test('handles conditional table responses and credential vending', async () => {
  const enrichment = { config: { setting: 'value' } };
  const responseContext = context({ loadTableEnrichment: () => enrichment });
  const url = 'http://catalog.invalid/v1/namespaces/db/tables/events?a=1';
  const etag = tableEtag(metadata.location, new URL(url), enrichment);
  const actionState = { value: 'before' };
  const notModified = await tableJsonResponse(
    responseContext,
    new Request(url, { headers: { 'if-none-match': `W/${etag}` } }),
    actionState,
    identifier,
    metadata,
    metadata.location,
  );
  assert.equal(notModified.status, 304);
  assert.equal(notModified.headers.get('etag'), etag);
  assert.equal(notModified.headers.get('cache-control'), 'no-store');

  const full = await tableJsonResponse(
    responseContext,
    request(),
    actionState,
    identifier,
    metadata,
  );
  assert.equal(full.status, 200);
  assert.equal(full.headers.get('etag'), null);
  assert.deepEqual((await full.json()).config, enrichment.config);

  const vendorCalls = [];
  const vendorContext = context({
    loadStorageCredentials: async (value) => {
      vendorCalls.push(value);
      return [credential];
    },
  });
  const delegated = await tableJsonResponse(
    vendorContext,
    new Request(url, {
      headers: {
        'if-none-match': etag,
        'x-iceberg-access-delegation': 'vended-credentials',
      },
    }),
    { value: 'before' },
    identifier,
    metadata,
    metadata.location,
  );
  assert.equal(delegated.status, 200);
  const body = await delegated.json();
  assert.deepEqual(body['storage-credentials'], [credential]);
  assert.equal(
    body.config['s3.client.refresh-credentials-endpoint'],
    '/v1/namespaces/db/tables/events/credentials',
  );
  assert.equal(vendorCalls[0].access, 'read-write');
});

test('respects delegation, remote signing fallback, and vending failures', async () => {
  const actionState = { value: 'before' };
  const ordinary = context();
  assert.equal(await authorizeVendedCredentialAccess(
    ordinary, request(), actionState, identifier,
  ), undefined);
  assert.deepEqual(await loadVendedCredentials(
    ordinary, request(), actionState, identifier, metadata,
  ), []);
  assert.deepEqual(await loadVendedCredentials(
    ordinary,
    request('/v1/namespaces/db/tables/events', {
      headers: { 'x-iceberg-access-delegation': 'none,vended-credentials' },
    }),
    actionState,
    identifier,
    metadata,
  ), []);

  const remoteSigning = context({
    signStorageRequest: async () => ({ url: 'https://signed.invalid' }),
  });
  assert.deepEqual(await loadVendedCredentials(
    remoteSigning,
    request('/v1/namespaces/db/tables/events', {
      headers: {
        'x-iceberg-access-delegation': 'vended-credentials,remote-signing',
      },
    }),
    actionState,
    identifier,
    metadata,
  ), []);

  const denied = context({
    authorize: () => {
      const error = new Error('denied');
      Object.assign(error, { code: 'ACCESS_DENIED' });
      throw error;
    },
    loadStorageCredentials: async () => [credential],
    signStorageRequest: async () => ({ url: 'https://signed.invalid' }),
  });
  actionState.value = 'before';
  assert.deepEqual(await loadVendedCredentials(
    denied,
    request('/v1/namespaces/db/tables/events', {
      headers: {
        'x-iceberg-access-delegation': 'vended-credentials,remote-signing',
      },
    }),
    actionState,
    identifier,
    metadata,
  ), []);
  assert.equal(actionState.value, 'before');

  const deniedWithoutFallback = context({
    authorize: () => false,
    loadStorageCredentials: async () => [credential],
  });
  await assert.rejects(authorizeVendedCredentialAccess(
    deniedWithoutFallback,
    request('/v1/namespaces/db/tables/events', {
      headers: { 'x-iceberg-access-delegation': 'vended-credentials' },
    }),
    actionState,
    identifier,
  ), { icebergCode: 'ACCESS_DENIED' });

  const emptyVendor = context({ loadStorageCredentials: async () => [] });
  await assert.rejects(loadVendedCredentials(
    emptyVendor,
    request('/v1/namespaces/db/tables/events', {
      headers: { 'x-iceberg-access-delegation': 'vended-credentials' },
    }),
    actionState,
    identifier,
    metadata,
  ), {
    icebergCode: 'UNSUPPORTED_FEATURE',
    message: /vendor scope and storage location/u,
  });
  await assert.rejects(loadVendedCredentials(
    ordinary,
    request('/v1/namespaces/db/tables/events/credentials'),
    actionState,
    identifier,
    metadata,
  ), {
    icebergCode: 'UNSUPPORTED_FEATURE',
    message: /Configure loadStorageCredentials/u,
  });

  let receivedVendorContext;
  const plannedVendor = context({
    loadStorageCredentials: async (value) => {
      receivedVendorContext = value;
      return [credential];
    },
  });
  const planRequest = request('/v1/namespaces/db/tables/events', {
    headers: { 'x-iceberg-access-delegation': 'vended-credentials' },
  });
  assert.deepEqual(await loadVendedCredentials(
    plannedVendor,
    planRequest,
    actionState,
    identifier,
    metadata,
    'plan-1',
    'read-only',
  ), [credential]);
  assert.deepEqual(receivedVendorContext, {
    request: planRequest,
    identifier,
    metadata,
    access: 'read-only',
    planId: 'plan-1',
  });
});
