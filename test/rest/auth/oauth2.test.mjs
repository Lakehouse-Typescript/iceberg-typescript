import assert from 'node:assert/strict';
import { inspect } from 'node:util';
import { test } from 'node:test';
import { RestCatalog, RestCatalogError } from '../../../dist/index.js';
import { RestOAuth2Error } from '../../../dist/entrypoints/rest.js';
import {
  RestOAuth2Session,
} from '../../../dist/catalog/rest/oauth2-session.js';
import { mockMethod } from '../../runtime/helpers.mjs';
import {
  accessType,
  authenticationFailure,
  catalogUrl,
  exchangeGrant,
  fixtures,
  identifier,
  json,
  tokenUrl,
} from '../oauth2-fixture.mjs';

test('calls OAuth fetch with the global function receiver', async (t) => {
  mockMethod(t, globalThis, 'fetch', async function (url, request) {
    assert.ok(this === undefined || this === globalThis);
    if (url.href === tokenUrl) {
      return json({ access_token: 'fixture-token', token_type: 'Bearer' });
    }
    assert.equal(request.headers.get('authorization'), 'Bearer fixture-token');
    return json({});
  });
  await RestCatalog.connect(catalogUrl, { oauth2: fixtures });
});

test(
  'OAuth2 authenticates bootstrap and shares proactive renewal without sharing an individual abort',
  async (t) => {
    let now = 10_000;
    mockMethod(t, Date, 'now', () => now);
    let requests = 0;
    let unblock;
    let pending;
    const waiting = new Promise((resolve) => {
      pending = resolve;
    });
    const gate = new Promise((resolve) => {
      unblock = resolve;
    });
    t.after(unblock);
    const catalog = await RestCatalog.connect(catalogUrl, {
      oauth2: {
        ...fixtures,
        scope: 'lake read',
        resource: ['https://one.invalid', 'https://two.invalid'],
        tokenHeaders: { 'x-issuer-only': 'token-routing' },
      },
      headers: { 'x-catalog-only': 'fixture-header' },
      async fetch(url, request) {
        if (url.origin === 'https://issuer.invalid') {
          assert.equal(url.href, tokenUrl);
          assert.equal(request.method, 'POST');
          assert.equal(request.redirect, 'error');
          assert.equal(
            request.headers.get('content-type'),
            'application/x-www-form-urlencoded',
          );
          assert.equal(request.headers.get('x-catalog-only'), null);
          assert.equal(request.headers.get('x-issuer-only'), 'token-routing');
          const header = request.headers.get('authorization');
          assert.equal(
            Buffer.from(header.slice(6), 'base64').toString(),
            'report+client%3Aone:fixture%2Bsecret%3Avalue',
          );
          const form = new URLSearchParams(request.body);
          assert.equal(form.get('grant_type'), 'client_credentials');
          assert.equal(form.get('client_secret'), null);
          assert.equal(form.get('scope'), 'lake read');
          assert.deepEqual(form.getAll('resource'), [
            'https://one.invalid',
            'https://two.invalid',
          ]);
          const attempt = ++requests;
          if (attempt === 2) {
            pending();
            await gate;
          }
          const expiry = Buffer.from(JSON.stringify({ exp: 12 })).toString(
            'base64url',
          );
          return json({
            access_token:
              attempt === 1 ? `header.${expiry}.signature` : 'renewed',
            token_type: 'BEARER',
            expires_in: 60,
          });
        }
        assert.equal(url.origin, catalogUrl);
        assert.equal(request.headers.get('x-catalog-only'), 'fixture-header');
        assert.equal(request.headers.get('x-issuer-only'), null);
        if (url.pathname === '/v1/config') {
          assert.match(
            request.headers.get('authorization'),
            /^Bearer header\./,
          );
          return json({
            overrides: {
              'oauth2-server-uri': 'https://other.invalid/token',
              credential: 'redacted',
              token: 'other',
            },
          });
        }
        assert.equal(request.headers.get('authorization'), 'Bearer renewed');
        assert.equal(url.pathname, '/v1/namespaces/test');
        return json({ namespace: ['test'], properties: { value: 'ok' } });
      },
    });
    assert.equal(requests, 1);
    assert.equal(catalog.properties.credential, undefined);
    assert.equal(catalog.properties.token, undefined);
    assert.ok(!inspect(catalog, { depth: 6 }).includes(fixtures.clientSecret));
    now += 2_001;
    const controller = new AbortController();
    const aborted = assert.rejects(
      catalog.loadTableMetadata(identifier, { signal: controller.signal }),
      /stop waiting/,
    );
    const scans = Promise.all([
      catalog.loadNamespace(['test']),
      catalog.loadNamespace(['test']),
    ]);
    await waiting;
    controller.abort(new Error('stop waiting'));
    await aborted;
    unblock();
    assert.deepEqual(await scans, [{ value: 'ok' }, { value: 'ok' }]);
    assert.equal(requests, 2);
  },
);

test(
  'OAuth2 exchanges subject and actor tokens, rotates refresh tokens and reacquires after invalid_grant',
  async (t) => {
    let now = 10_000;
    mockMethod(t, Date, 'now', () => now);
    const forms = [];
    let subjects = 0;
    let current;
    const catalog = await RestCatalog.connect(catalogUrl, {
      oauth2: {
        tokenUrl,
        grantType: 'token_exchange',
        subjectToken: async () => `subject:${++subjects}`,
        subjectTokenType: 'urn:ietf:params:oauth:token-type:id_token',
        actorToken: 'actor+credential',
        actorTokenType: accessType,
        audience: 'iceberg',
      },
      async fetch(url, request) {
        if (url.origin === catalogUrl) {
          assert.equal(
            request.headers.get('authorization'),
            'Bearer ' + current,
          );
          return json(url.pathname === '/v1/config' ? {} : { properties: {} });
        }
        assert.equal(request.headers.get('authorization'), null);
        const form = Object.fromEntries(new URLSearchParams(request.body));
        forms.push(form);
        if (form.refresh_token === 'refresh-two') {
          return json(
            {
              error: 'invalid_grant',
              error_description: 'private provider data',
            },
            { status: 400 },
          );
        }
        current = 'issued-' + forms.length;
        return json({
          access_token: current,
          token_type: 'Bearer',
          expires_in: 5,
          refresh_token: form.refresh_token ? 'refresh-two' : 'refresh-one',
        });
      },
    });
    for (const count of [2, 4]) {
      now += 5_001;
      await catalog.loadNamespace(['test']);
      assert.equal(forms.length, count);
    }
    const exchange = {
      grant_type: exchangeGrant,
      subject_token: 'subject:1',
      subject_token_type: 'urn:ietf:params:oauth:token-type:id_token',
      requested_token_type: accessType,
      actor_token: 'actor+credential',
      actor_token_type: accessType,
      audience: 'iceberg',
    };
    assert.deepEqual(forms, [
      exchange,
      {
        grant_type: 'refresh_token',
        refresh_token: 'refresh-one',
        audience: 'iceberg',
      },
      {
        grant_type: 'refresh_token',
        refresh_token: 'refresh-two',
        audience: 'iceberg',
      },
      { ...exchange, subject_token: 'subject:2' },
    ]);
  },
);

test(
  'OAuth2 retries rejected catalog tokens once and preserves table tokens and idempotency keys',
  async () => {
    let grants = 0;
    let reads = 0;
    const posts = [];
    const catalog = await RestCatalog.connect(catalogUrl, {
      oauth2: fixtures,
      async fetch(url, request) {
        if (url.origin === 'https://issuer.invalid') {
          return json({
            access_token: 'token-' + ++grants,
            token_type: 'Bearer',
          });
        }
        const authorization = request.headers.get('authorization');
        if (url.pathname === '/v1/config') {
          assert.equal(authorization, 'Bearer token-1');
          return json({ 'idempotency-key-lifetime': 'PT1H' });
        }
        if (url.pathname.endsWith('/credentials')) {
          assert.equal(authorization, 'Bearer table-token');
          return authenticationFailure();
        }
        if (request.method === 'GET') {
          if (++reads === 1) {
            assert.equal(authorization, 'Bearer token-1');
            return authenticationFailure();
          }
          assert.equal(authorization, 'Bearer token-2');
          return json({ properties: {} });
        }
        posts.push([request.headers.get('idempotency-key'), request.body]);
        if (posts.length === 1) {
          assert.equal(authorization, 'Bearer token-2');
          return json(
            { error: { type: 'AuthenticationTimeout', message: 'Expired' } },
            { status: 419 },
          );
        }
        assert.equal(authorization, 'Bearer token-3');
        return json({ updated: ['x'], removed: [], missing: [] });
      },
    });
    await catalog.loadNamespace(['test']);
    await assert.rejects(
      catalog.loadTableCredentials(identifier, { token: 'table-token' }),
      (error) => error instanceof RestCatalogError && error.status === 401,
    );
    assert.equal(grants, 2);
    await catalog.updateNamespaceProperties(['test'], { updates: { x: 'y' } });
    assert.equal(grants, 3);
    assert.equal(posts.length, 2);
    assert.ok(posts[0][0]);
    assert.deepEqual(posts[0], posts[1]);
  },
);

test(
  'OAuth2 refreshes once on a bare Bearer challenge',
  async () => {
    const cases = [
      { challenge: 'Bearer', rejects: 1, refreshes: 1 },
      { challenge: 'bEaReR', rejects: 2, refreshes: 1 },
      {
        challenge: 'Bearer error="insufficient_scope"',
        rejects: 1,
        refreshes: 0,
      },
      { challenge: 'Basic realm="Bearer"', rejects: 1, refreshes: 0 },
    ];
    for (const { challenge, rejects, refreshes } of cases) {
      let grants = 0;
      const tokens = [];
      const catalog = await RestCatalog.connect(catalogUrl, {
        oauth2: fixtures,
        async fetch(url, request) {
          if (url.href === tokenUrl) {
            return json({
              access_token: 'token-' + ++grants,
              token_type: 'Bearer',
            });
          }
          if (url.pathname === '/v1/config') {
            return json({});
          }
          tokens.push(request.headers.get('authorization'));
          return tokens.length <= rejects
            ? new Response(null, {
                status: 401,
                headers: { 'www-authenticate': challenge },
              })
            : json({ properties: {} });
        },
      });
      const read = catalog.loadNamespace(['test']);
      if (refreshes && rejects === 1) {
        await read;
      } else {
        await assert.rejects(read, { status: 401 });
      }
      assert.equal(grants, refreshes + 1);
      assert.deepEqual(
        tokens,
        refreshes ? ['Bearer token-1', 'Bearer token-2'] : ['Bearer token-1'],
      );
    }
  },
);

test(
  'OAuth2 never retries a mutation after its idempotency key expires',
  async (t) => {
    let now = 0;
    mockMethod(t, performance, 'now', () => now);
    for (const [lifetime, expireDuringRefresh] of [
      ['PT0.01S', false],
      ['PT0.01S', true],
      ['PT-5M', false],
    ]) {
      let grants = 0;
      let mutations = 0;
      const catalog = await RestCatalog.connect(catalogUrl, {
        oauth2: fixtures,
        async fetch(url, request) {
          if (url.origin === 'https://issuer.invalid') {
            if (++grants === 2) {
              now += 10;
            }
            return json({
              access_token: 'token-' + grants,
              token_type: 'Bearer',
            });
          }
          if (url.pathname === '/v1/config') {
            return json({ 'idempotency-key-lifetime': lifetime });
          }
          if (request.method === 'POST') {
            assert.equal(++mutations, 1);
            assert.ok(request.headers.has('idempotency-key'));
            if (!expireDuringRefresh && lifetime === 'PT0.01S') {
              now += 10;
            }
            return authenticationFailure();
          }
          assert.equal(request.headers.get('authorization'), 'Bearer token-2');
          return json({ properties: {} });
        },
      });
      await assert.rejects(catalog.createNamespace(['test']), {
        status: 401,
        message: 'Invalid token',
      });
      assert.equal(grants, expireDuringRefresh ? 2 : 1);
      await catalog.loadNamespace(['test']);
      assert.equal(grants, 2);
    }
  },
);

test(
  'OAuth2 uses a same-origin fallback and accepts a bare secret and N_A',
  async () => {
    const paths = [];
    await RestCatalog.connect(catalogUrl, {
      properties: { credential: 'fixture-secret' },
      async fetch(url, request) {
        assert.equal(url.origin, catalogUrl);
        paths.push(url.pathname);
        if (url.pathname === '/v1/oauth/tokens') {
          const form = new URLSearchParams(request.body);
          assert.equal(form.get('client_id'), null);
          assert.equal(form.get('client_secret'), 'fixture-secret');
          return json({ access_token: 'fixture-token', token_type: 'N_A' });
        }
        assert.equal(
          request.headers.get('authorization'), 'Bearer fixture-token',
        );
        return json({});
      },
    });
    assert.deepEqual(paths, ['/v1/oauth/tokens', '/v1/config']);
  },
);

test(
  'OAuth2 uses secure endpoints and keeps token endpoint errors free of credentials',
  async () => {
    let calls = 0;
    const fail = async () => {
      calls++;
      throw new Error('unexpected fetch');
    };
    await assert.rejects(
      RestCatalog.connect(catalogUrl, {
        oauth2: { ...fixtures, tokenUrl: '//other.invalid/token' },
        fetch: fail,
      }),
      /catalog origin/,
    );
    await assert.rejects(
      RestCatalog.connect('http://catalog.invalid', {
        oauth2: fixtures,
        fetch: fail,
      }),
      /requires HTTPS/,
    );
    await assert.rejects(
      RestCatalog.connect(catalogUrl, {
        oauth2: { ...fixtures, tokenUrl: 'http://issuer.invalid/token' },
        fetch: fail,
      }),
      /requires HTTPS/,
    );
    assert.equal(calls, 0);
    await assert.rejects(
      RestCatalog.connect(catalogUrl, {
        oauth2: fixtures,
        async fetch(url) {
          assert.equal(url.origin, 'https://issuer.invalid');
          return json(
            {
              error: 'invalid_client',
              error_description: fixtures.clientSecret,
            },
            { status: 400 },
          );
        },
      }),
      (error) =>
        error instanceof RestOAuth2Error &&
        error.code === 'invalid_client' &&
        !inspect(error).includes(fixtures.clientSecret),
    );
  },
);

test(
  'OAuth2 retires a rejected token while preserving non-idempotent commit outcomes',
  async () => {
    let grants = 0;
    let mutations = 0;
    const catalog = await RestCatalog.connect(catalogUrl, {
      oauth2: fixtures,
      async fetch(url, request) {
        if (url.origin === 'https://issuer.invalid') {
          if (++grants === 2) {
            return json({ error: 'invalid_client' }, { status: 401 });
          }
          return json({
            access_token: 'token-' + grants,
            token_type: 'Bearer',
          });
        }
        if (url.pathname === '/v1/config') {
          return json({});
        }
        if (request.method === 'POST') {
          mutations++;
          assert.equal(request.headers.get('authorization'), 'Bearer token-1');
          return authenticationFailure();
        }
        assert.equal(request.headers.get('authorization'), 'Bearer token-3');
        return json({ properties: {} });
      },
    });
    const commit = () =>
      catalog.commitTable({
        identifier,
        requirements: [],
        updates: [{ action: 'set-properties', updates: { x: 'y' } }],
      });
    await assert.rejects(
      commit(),
      (error) => error instanceof RestCatalogError && error.status === 401,
    );
    assert.equal(mutations, 1);
    assert.equal(grants, 1);
    await assert.rejects(
      commit(),
      (error) =>
        error instanceof RestOAuth2Error && error.code === 'invalid_client',
    );
    assert.equal(mutations, 1);
    assert.equal(grants, 2);
    await catalog.loadNamespace(['test']);
    assert.equal(grants, 3);
  },
);

test(
  'validates OAuth2 session settings and reuses an initial token',
  async () => {
  const base = new URL(catalogUrl);
  const settings = {
    tokenUrl,
    clientSecret: 'secret',
    clientAuth: 'client_secret_post',
  };
  const neverFetch = async () => {
    throw new Error('unexpected token request');
  };
  for (const [options, message] of [
    [{ ...settings, tokenHeaders: { authorization: 'Bearer supplied' } },
      /manages the token endpoint Authorization header/],
    [{ ...settings, tokenExpiresInMs: 0 }, /Invalid OAuth2 token lifetime/],
    [{ ...settings, clientAuth: 'private_key_jwt' },
      /Invalid OAuth2 client authentication method/],
    [{ ...settings, clientSecret: '' }, /needs an ID and secret/],
    [{ ...settings, initialToken: 'token with spaces' },
      /Invalid initial OAuth2 bearer token/],
    [{
      tokenUrl,
      grantType: 'token_exchange',
      subjectToken: 'subject',
      actorTokenType: accessType,
    }, /actor token type requires an actor token/],
  ]) {
    assert.throws(
      () => new RestOAuth2Session(base, options, neverFetch),
      message,
    );
  }

  const session = new RestOAuth2Session(
    base,
    { ...settings, initialToken: 'opaque-token', refresh: false },
    neverFetch,
  );
  assert.equal((await session.token()).value, 'opaque-token');
  },
);

test(
  'handles OAuth2 token source, response, redirect, and timeout failures',
  async () => {
  const base = new URL(catalogUrl);
  const tokenError = (code) =>
    (error) => error instanceof RestOAuth2Error && error.code === code;

  const subject = new RestOAuth2Session(base, {
    tokenUrl,
    grantType: 'token_exchange',
    subjectToken: () => {
      throw new Error('private subject token');
    },
  }, async () => {
    throw new Error('unexpected token request');
  });
  await assert.rejects(subject.token(), tokenError('invalid_source_token'));
  const emptySubject = new RestOAuth2Session(base, {
    tokenUrl,
    grantType: 'token_exchange',
    subjectToken: '',
  }, async () => {
    throw new Error('unexpected token request');
  });
  await assert.rejects(
    emptySubject.token(),
    tokenError('invalid_source_token'),
  );

  let actorRequests = 0;
  const actor = RestOAuth2Session.scoped(base, {
    tokenUrl,
    grantType: 'token_exchange',
    subjectToken: 'subject',
    actorToken: 'actor\nwith newline',
  }, async () => {
    actorRequests++;
    return json({});
  });
  await assert.rejects(actor.token(), tokenError('invalid_source_token'));
  assert.equal(actorRequests, 0);

  const cases = [
    [
      async () => {
        throw new Error('private transport details');
      },
      'request_failed',
    ],
    [async () => new Response('not JSON'), 'invalid_response'],
    [async () => Response.json('scalar'), 'invalid_response'],
    [async () => ({
      redirected: true,
      type: 'default',
      status: 302,
      body: null,
    }), 'unexpected_redirect'],
    [async () => ({
      redirected: false,
      type: 'opaqueredirect',
      status: 0,
      body: null,
    }), 'unexpected_redirect'],
    [async () => ({
      redirected: true,
      type: 'default',
      status: 302,
      body: { cancel: async () => {} },
    }), 'unexpected_redirect'],
    [async () => json({ error: 'provider_specific_error' }, { status: 400 }),
      'http_error'],
    [async () => json({
      access_token: 'token', token_type: 'Bearer', expires_in: '60',
    }), 'invalid_response'],
    [async () => json({
      access_token: 'token', token_type: 'Bearer', refresh_token: '',
    }), 'invalid_response'],
    [async () => json({
      access_token: 'header.eyJleHAiOjF9.signature',
      token_type: 'Bearer',
      expires_in: 60,
    }), 'expired_response'],
  ];
  for (const [transport, code] of cases) {
    const session = new RestOAuth2Session(
      base,
      { tokenUrl, clientSecret: 'secret', clientAuth: 'client_secret_post' },
      transport,
    );
    await assert.rejects(session.token(), tokenError(code));
  }

  const timedOut = new RestOAuth2Session(
    base,
    { tokenUrl, clientSecret: 'secret', clientAuth: 'client_secret_post' },
    () => new Promise(() => {}),
    5,
  );
  await assert.rejects(timedOut.token(), tokenError('timeout'));

  const tokenValue = 'header.W10.signature';
  const resourceSession = new RestOAuth2Session(
    base,
    {
      tokenUrl,
      clientSecret: 'secret',
      clientAuth: 'client_secret_post',
      resource: 'https://one.invalid',
    },
    async (_url, request) => {
      const form = new URLSearchParams(request.body);
      assert.deepEqual(form.getAll('resource'), ['https://one.invalid']);
      return json({ access_token: tokenValue, token_type: 'Bearer' });
    },
  );
  assert.equal((await resourceSession.token()).value, tokenValue);
  },
);

test('scoped OAuth2 exchanges only its configured optional fields', async () => {
  const requests = [];
  const transport = async (_url, request) => {
    requests.push({
      authorization: request.headers.get('authorization'),
      form: new URLSearchParams(request.body),
    });
    return json({
      access_token: 'header.bm90IGpzb24.signature',
      token_type: 'Bearer',
    });
  };
  const parent = new RestOAuth2Session(
    new URL(catalogUrl),
    {
      tokenUrl,
      grantType: 'token_exchange',
      subjectToken: 'parent-subject',
      initialToken: 'actor-token',
    },
    transport,
  );

  const scoped = parent.scoped('table-subject', 'table-subject-type');
  assert.equal(
    (await scoped.token()).value,
    'header.bm90IGpzb24.signature',
  );
  assert.equal(requests.length, 1);
  assert.equal(requests[0].authorization, 'Bearer actor-token');
  assert.deepEqual(Object.fromEntries(requests[0].form), {
    grant_type: exchangeGrant,
    subject_token: 'table-subject',
    subject_token_type: 'table-subject-type',
    requested_token_type: accessType,
    actor_token: 'actor-token',
    actor_token_type: accessType,
  });
});

test(
  'scoped OAuth2 refreshes through its actor and keeps its token parameters',
  async (t) => {
    let now = 1_000;
    mockMethod(t, Date, 'now', () => now);
    const requests = [];
    const parent = new RestOAuth2Session(
      new URL(catalogUrl),
      {
        tokenUrl,
        grantType: 'token_exchange',
        subjectToken: 'parent-subject',
        scope: 'lake read',
        audience: 'iceberg',
        resource: ['https://one.invalid', 'https://two.invalid'],
        tokenHeaders: { 'x-issuer-only': 'yes' },
        refresh: true,
        tokenExpiresInMs: 10_000,
        initialToken: 'actor-token',
      },
      async (_url, request) => {
        const form = new URLSearchParams(request.body);
        requests.push({
          authorization: request.headers.get('authorization'),
          issuer: request.headers.get('x-issuer-only'),
          form,
        });
        return json({
          access_token: `child-${requests.length}`,
          token_type: 'Bearer',
          expires_in: requests.length === 1 ? 1 : 10,
          ...(requests.length === 1 && { refresh_token: 'child-refresh' }),
        });
      },
    );
    const scoped = parent.scoped('table-subject', 'table-subject-type');

    assert.equal((await scoped.token()).value, 'child-1');
    now += 2_000;
    assert.equal((await scoped.token()).value, 'child-2');
    assert.equal(requests.length, 2);
    for (const request of requests) {
      assert.equal(request.authorization, 'Bearer actor-token');
      assert.equal(request.issuer, 'yes');
      assert.equal(request.form.get('scope'), 'lake read');
      assert.equal(request.form.get('audience'), 'iceberg');
      assert.deepEqual(request.form.getAll('resource'), [
        'https://one.invalid',
        'https://two.invalid',
      ]);
    }
    assert.equal(requests[1].form.get('grant_type'), 'refresh_token');
    assert.equal(requests[1].form.get('refresh_token'), 'child-refresh');
    assert.equal(requests[1].form.has('actor_token'), false);
  },
);

test('does not retry a refresh after a token endpoint network failure',
  async (t) => {
    let now = 1_000;
    mockMethod(t, Date, 'now', () => now);
    let requests = 0;
    const session = new RestOAuth2Session(
      new URL(catalogUrl),
      {
        tokenUrl,
        clientId: 'client',
        clientSecret: 'secret',
        tokenExpiresInMs: 1_000,
      },
      async () => {
        if (++requests > 1) {
          throw new Error('private transport details');
        }
        return json({
          access_token: 'first-token',
          token_type: 'Bearer',
          expires_in: 1,
          refresh_token: 'first-refresh',
        });
      },
    );

    await session.token();
    now += 2_000;
    await assert.rejects(
      session.token(),
      (error) => error instanceof RestOAuth2Error &&
        error.code === 'request_failed',
    );
    assert.equal(requests, 2);
  },
);

test('client-secret POST includes a configured client ID', async () => {
  const session = new RestOAuth2Session(
    new URL(catalogUrl),
    {
      tokenUrl,
      clientId: 'post-client',
      clientSecret: 'secret',
      clientAuth: 'client_secret_post',
    },
    async (_url, request) => {
      const form = new URLSearchParams(request.body);
      assert.equal(form.get('client_id'), 'post-client');
      assert.equal(form.get('client_secret'), 'secret');
      return json({ access_token: 'post-token', token_type: 'Bearer' });
    },
  );
  assert.equal((await session.token()).value, 'post-token');
});

test('falls back to client credentials when a refresh grant is unsupported',
  async (t) => {
    let now = 1_000;
    mockMethod(t, Date, 'now', () => now);
    const grants = [];
    const session = new RestOAuth2Session(
      new URL(catalogUrl),
      {
        tokenUrl,
        clientId: 'client',
        clientSecret: 'secret',
        tokenExpiresInMs: 1_000,
      },
      async (_url, request) => {
        const form = new URLSearchParams(request.body);
        grants.push(form.get('grant_type'));
        if (form.get('grant_type') === 'refresh_token') {
          return json({ error: 'unsupported_grant_type' }, { status: 400 });
        }
        return json({
          access_token: 'token-' + grants.length,
          token_type: 'Bearer',
          ...(grants.length === 1 && {
            expires_in: 1,
            refresh_token: 'refresh-one',
          }),
        });
      },
    );

    assert.equal((await session.token()).value, 'token-1');
    now += 2_000;
    assert.equal((await session.token()).value, 'token-3');
    assert.deepEqual(grants, [
      'client_credentials',
      'refresh_token',
      'client_credentials',
    ]);
  },
);
