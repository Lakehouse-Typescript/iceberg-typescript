import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createRestServerContext,
} from '../../../dist/catalog/server/rest/transport/protocol.js';
import {
  signTableRequest,
} from '../../../dist/catalog/server/rest/transport/sign.js';

const identifier = { namespace: ['db'], name: 'events' };
const metadata = { location: 's3://bucket/metadata' };
const signedResult = {
  uri: 'https://signed.invalid/object',
  headers: { authorization: ['signed', 'secondary'] },
};

function request(method = 'GET') {
  return new Request(
    'http://catalog.invalid/v1/namespaces/db/tables/events/sign',
    {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        uri: 's3://bucket/object',
        region: 'us-east-1',
        method,
        headers: { host: ['bucket'] },
      }),
    },
  );
}

function context(
  options = {},
  table = { metadata, directory: 's3://bucket/table' },
) {
  const catalog = {
    warehouse: '/warehouse',
    async loadTable() {
      return table;
    },
  };
  return createRestServerContext(catalog, {
    allowUnauthenticated: true,
    signStorageRequest: async () => signedResult,
    ...options,
  });
}

test('signs read requests with read-only access and defaults to no-cache',
  async () => {
    const actions = [];
    const calls = [];
    const server = context({
      authorize: ({ action }) => {
        actions.push(action);
        return action === 'table.sign' || action === 'table.data.read';
      },
      signStorageRequest: async (input) => {
        calls.push(input);
        return signedResult;
      },
    });

    const response = await signTableRequest(
      server, request('GET'), identifier, { value: '' },
    );

    assert.equal(response.status, 200);
    assert.equal(response.headers.get('cache-control'), 'no-cache');
    assert.deepEqual(await response.json(), {
      uri: signedResult.uri,
      headers: signedResult.headers,
    });
    assert.deepEqual(actions, [
      'table.sign', 'table.data.write', 'table.data.read',
    ]);
    assert.equal(calls[0].tableLocation, 's3://bucket/table');
    assert.deepEqual(calls[0].signingRequest.headers, { host: ['bucket'] });
  });

test('signs write requests and permits private cache responses', async () => {
  const actions = [];
  const calls = [];
  const server = context({
    authorize: ({ action }) => {
      actions.push(action);
      return action === 'table.sign' || action === 'table.data.write';
    },
    signStorageRequest: async (input) => {
      calls.push(input);
      return { ...signedResult, cacheControl: 'private' };
    },
  }, { metadata });

  const response = await signTableRequest(
    server, request('PUT'), identifier, { value: '' },
  );

  assert.equal(response.headers.get('cache-control'), 'private');
  assert.deepEqual(actions, ['table.sign', 'table.data.write']);
  assert.equal(calls[0].tableLocation, metadata.location);
});

test('rejects restricted HEAD access before invoking the signer', async () => {
  let signerCalled = false;
  const server = context({
    loadTableEnrichment: async () => ({
      readRestrictions: { 'required-row-filter': false },
    }),
    signStorageRequest: async () => {
      signerCalled = true;
      return signedResult;
    },
  });

  await assert.rejects(signTableRequest(
    server, request('HEAD'), identifier, { value: '' },
  ), { icebergCode: 'ACCESS_DENIED' });
  assert.equal(signerCalled, false);
});

test('reports missing signer and invalid signer responses', async () => {
  const noSigner = createRestServerContext({ warehouse: '/warehouse' }, {
    allowUnauthenticated: true,
  });
  await assert.rejects(signTableRequest(
    noSigner, request(), identifier, { value: '' },
  ), { icebergCode: 'UNSUPPORTED_FEATURE' });

  const invalidCacheControl = context({
    signStorageRequest: async () => ({
      ...signedResult,
      cacheControl: 'public',
    }),
  });
  await assert.rejects(signTableRequest(
    invalidCacheControl, request('POST'), identifier, { value: '' },
  ), { icebergCode: 'INVALID_RESPONSE' });

  const invalidResult = context({
    signStorageRequest: async () => ({ uri: 'not a URL', headers: {} }),
  });
  await assert.rejects(signTableRequest(
    invalidResult, request('POST'), identifier, { value: '' },
  ), { icebergCode: 'INVALID_ARGUMENT' });
});
