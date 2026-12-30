import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from '../../../dist/index.js';
import { createIcebergRestTableAccessHandler } from
  '../../../dist/entrypoints/server.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const metadata = createMetadata('file:///warehouse/db/events', schema);

function handler(options) {
  return createIcebergRestTableAccessHandler({
    warehouse: '/warehouse',
    async loadTable() {
      return { metadata, directory: metadata.location };
    },
  }, options);
}

function tableRequest() {
  return new Request(
    'http://catalog.invalid/v1/namespaces/db/tables/events',
  );
}

test('resolves a principal and passes its roles to table authorization',
  async () => {
    const received = [];
    const response = await handler({
      resolvePrincipal: () => ({ id: 'reader', roles: ['analyst', 'reader'] }),
      authorize: ({ action, principal }) => {
        received.push({ action, principal });
        return true;
      },
    })(tableRequest());

    assert.equal(response.status, 200);
    assert.deepEqual(received, [{
      action: 'table.read',
      principal: { id: 'reader', roles: ['analyst', 'reader'] },
    }]);
  });

test('uses the authorizer principal resolver when no explicit resolver exists',
  async () => {
    let principal;
    const authorize = ({ principal: value }) => {
      principal = value;
      return true;
    };
    authorize.resolvePrincipal = () => ({ id: 'from-authorizer' });

    const response = await handler({ authorize })(tableRequest());

    assert.equal(response.status, 200);
    assert.deepEqual(principal, { id: 'from-authorizer' });
  });

test('accepts anonymous fallback only when unauthenticated access is enabled',
  async () => {
    const open = await handler({
      allowUnauthenticated: true,
      resolvePrincipal: () => undefined,
    })(tableRequest());
    assert.equal(open.status, 200);

    const restricted = await handler({
      allowUnauthenticated: true,
      resolvePrincipal: () => undefined,
      authorize: () => true,
    })(tableRequest());
    assert.equal(restricted.status, 401);
  });

test('routes table subresources with prepared idempotency context', async () => {
  const tableHandler = handler({
    allowUnauthenticated: true,
    signStorageRequest: async () => ({
      uri: 'https://signed.invalid/object',
      headers: {},
    }),
    idempotency: {
      store: { run() {} },
      keyLifetime: 'PT1S',
    },
  });
  const signed = await tableHandler(new Request(
    'http://catalog.invalid/v1/namespaces/db/tables/events/sign',
    {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'idempotency-key': '018f47e2-7d88-7abc-8def-0123456789ab',
      },
      body: JSON.stringify({
        uri: 's3://bucket/object',
        region: 'us-east-1',
        method: 'GET',
        headers: {},
      }),
    },
  ));
  assert.equal(signed.status, 200);

  const missing = await tableHandler(new Request(
    'http://catalog.invalid/v1/namespaces/db/tables/events/unknown',
  ));
  assert.equal(missing.status, 404);
});

test('rejects malformed principal IDs and role lists', async () => {
  const invalidPrincipals = [
    null,
    {},
    { id: '' },
    { id: 'reader', roles: 'analyst' },
    { id: 'reader', roles: Array(257).fill('analyst') },
    { id: 'reader', roles: ['analyst', ' '] },
    { id: 'reader', roles: ['analyst', 1] },
  ];

  for (const principal of invalidPrincipals) {
    const errors = [];
    const response = await handler({
      resolvePrincipal: () => principal,
      authorize: () => true,
      onError: (error) => errors.push(error),
    })(tableRequest());
    assert.equal(response.status, 401);
    assert.equal(errors[0]?.icebergCode, 'AUTHENTICATION_FAILED');
  }
});
