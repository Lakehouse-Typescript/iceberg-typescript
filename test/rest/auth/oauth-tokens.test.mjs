import assert from 'node:assert/strict';
import { test } from 'node:test';
import { issueOAuthToken } from
  '../../../dist/catalog/server/oauth-tokens.js';

const endpoint = 'https://catalog.example/v1/oauth/tokens';

function request(fields, headers = {}) {
  return new Request(endpoint, {
    method: 'POST',
    headers: {
      'content-type': 'application/x-www-form-urlencoded',
      ...headers,
    },
    body: new URLSearchParams(fields),
  });
}

async function responseBody(response) {
  return response.json();
}

test(
  'issues OAuth tokens from Basic client credentials and scopes',
  async () => {
  let context;
  const credentials = Buffer.from('client+id:secret%2B').toString('base64');
  const response = await issueOAuthToken(
    async (value) => {
      context = value;
      return { accessToken: 'access-token', expiresIn: 300, scope: 'read' };
    },
    request(
      { grant_type: 'client_credentials', scope: 'read write' },
      { authorization: `Basic ${credentials}` },
    ),
  );

  assert.equal(response.status, 200);
  assert.equal(response.headers.get('cache-control'), 'no-store');
  assert.equal(response.headers.get('pragma'), 'no-cache');
  assert.deepEqual(await responseBody(response), {
    access_token: 'access-token',
    token_type: 'bearer',
    expires_in: 300,
    scope: 'read',
  });
  assert.deepEqual(
    {
      grantType: context.grantType,
      clientId: context.clientId,
      clientSecret: context.clientSecret,
      scope: context.scope,
    },
    {
      grantType: 'client_credentials',
      clientId: 'client id',
      clientSecret: 'secret+',
      scope: 'read write',
    },
  );
  },
);

test('accepts form credentials and omits an absent scope', async () => {
  const response = await issueOAuthToken(
    async ({ clientId, clientSecret, scope }) => {
      assert.equal(clientId, 'client');
      assert.equal(clientSecret, 'secret');
      assert.equal(scope, undefined);
      return { accessToken: 'token', expiresIn: 1 };
    },
    request({
      grant_type: 'client_credentials',
      client_id: 'client',
      client_secret: 'secret',
    }),
  );

  assert.deepEqual(await responseBody(response), {
    access_token: 'token',
    token_type: 'bearer',
    expires_in: 1,
  });
});

test(
  'rejects malformed token requests before invoking the issuer',
  async () => {
  const issuer = () => assert.fail('issuer should not be called');
  const cases = [
    [new Request(endpoint, { method: 'POST', body: 'grant_type=x' }), 400,
      'invalid_request'],
    [request({ client_id: 'client', client_secret: 'secret' }), 400,
      'invalid_request'],
    [request({ grant_type: 'password' }), 400, 'unsupported_grant_type'],
    [request({ grant_type: 'client_credentials', client_id: 'client' }), 400,
      'invalid_request'],
    [request({
      grant_type: 'client_credentials',
      client_id: 'client',
      client_secret: 'secret',
    }, { authorization: 'Basic !!!' }), 401, 'invalid_client'],
    [request({
      grant_type: 'client_credentials',
      client_id: 'client',
      client_secret: 'secret',
    }, { authorization: 'Basic Y2xpZW50OnNlY3JldA==' }), 400,
      'invalid_request'],
    [new Request(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body: 'grant_type=client_credentials&client_id=x&client_id=y',
    }), 400, 'invalid_request'],
    [new Request(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body: 'grant_type=client_credentials&scope=%',
    }), 400, 'invalid_request'],
  ];

  for (const [input, status, error] of cases) {
    const response = await issueOAuthToken(issuer, input);
    assert.equal(response.status, status);
    assert.equal((await responseBody(response)).error, error);
    assert.equal(response.headers.get('cache-control'), 'no-store');
    if (status === 401) {
      assert.equal(
        response.headers.get('www-authenticate'),
        'Basic realm="iceberg-catalog"',
      );
    }
  }
  },
);

test('reports issuer failures and validates returned grants', async () => {
  const input = request({
    grant_type: 'client_credentials',
    client_id: 'client',
    client_secret: 'secret',
  });
  const cases = [
    [undefined, 401, 'invalid_client'],
    [{ error: 'invalid_client', errorDescription: 'bad credentials' }, 401,
      'invalid_client'],
    [{ error: 'unauthorized_client' }, 400, 'unauthorized_client'],
    [{ error: 'invalid_scope' }, 400, 'invalid_scope'],
    [null, 503, 'server_error'],
    [{ accessToken: '', expiresIn: 1 }, 503, 'server_error'],
    [{ accessToken: 'token', expiresIn: 0 }, 503, 'server_error'],
    [{ accessToken: 'token', expiresIn: 1.5 }, 503, 'server_error'],
    [{ accessToken: 'token', expiresIn: 1, scope: 42 }, 503, 'server_error'],
  ];

  for (const [issued, status, error] of cases) {
    const response = await issueOAuthToken(async () => issued, input.clone());
    assert.equal(response.status, status);
    assert.equal((await responseBody(response)).error, error);
  }

  const missingIssuer = await issueOAuthToken(undefined, input.clone());
  assert.equal(missingIssuer.status, 503);
  assert.equal((await responseBody(missingIssuer)).error, 'server_error');
  const thrown = await issueOAuthToken(async () => {
    throw new Error('issuer unavailable');
  }, input.clone());
  assert.equal(thrown.status, 503);
  assert.equal((await responseBody(thrown)).error, 'server_error');
});

test(
  'rejects token requests and grants that exceed configured size limits',
  async () => {
  const oversizedRequest = new Request(endpoint, {
    method: 'POST',
    headers: { 'content-type': 'application/x-www-form-urlencoded' },
    body: 'grant_type=client_credentials&' + 'x'.repeat(64 * 1024),
  });
  const invalidRequest = await issueOAuthToken(undefined, oversizedRequest);
  assert.equal(invalidRequest.status, 400);

  const valid = request({
    grant_type: 'client_credentials',
    client_id: 'client',
    client_secret: 'secret',
  });
  const oversizedToken = await issueOAuthToken(async () => ({
    accessToken: 'x'.repeat(64 * 1024 + 1),
    expiresIn: 1,
  }), valid);
  assert.equal(oversizedToken.status, 503);
  },
);
