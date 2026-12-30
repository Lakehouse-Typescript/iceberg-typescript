import assert from 'node:assert/strict';
import {
  constants,
  createHmac,
  generateKeyPairSync,
  sign as cryptoSign,
} from 'node:crypto';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { createIcebergRestOidcPrincipalResolver } from
  '../../../dist/entrypoints/server.js';

function hasCode(code) {
  return (error) => error?.icebergCode === code;
}

async function listen(server) {
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address === 'object');
  return `http://127.0.0.1:${address.port}`;
}

function close(server) {
  return new Promise((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
  });
}

function signedJwt(claims, protectedHeader, key) {
  const header = { typ: 'at+jwt', ...protectedHeader };
  const encodedHeader = Buffer.from(JSON.stringify(header))
    .toString('base64url');
  const encodedPayload = Buffer.from(JSON.stringify(claims))
    .toString('base64url');
  const signingInput = encodedHeader + '.' + encodedPayload;
  const algorithm = header.alg;
  let hash = 'sha512';
  if (algorithm.endsWith('256')) {
    hash = 'sha256';
  } else if (algorithm.endsWith('384')) {
    hash = 'sha384';
  }
  let signature;
  if (algorithm.startsWith('HS')) {
    signature = createHmac(hash, key).update(signingInput).digest();
  } else {
    let signingKey = key;
    if (algorithm.startsWith('PS')) {
      signingKey = {
        key,
        padding: constants.RSA_PKCS1_PSS_PADDING,
        saltLength: constants.RSA_PSS_SALTLEN_DIGEST,
      };
    } else if (algorithm.startsWith('ES')) {
      signingKey = { key, dsaEncoding: 'ieee-p1363' };
    }
    signature = cryptoSign(
      algorithm.startsWith('Ed') ? null : hash,
      Buffer.from(signingInput),
      signingKey,
    );
  }
  return signingInput + '.' + signature.toString('base64url');
}

function compactJwt(protectedHeader, claims, signature = 'AA') {
  const encode = (value) => Buffer.from(JSON.stringify(value))
    .toString('base64url');
  return `${encode(protectedHeader)}.${encode(claims)}.${signature}`;
}

test('OIDC resolver verifies local JWKS tokens and maps principal claims',
  async (t) => {
    const { privateKey, publicKey } = generateKeyPairSync('rsa', {
      modulusLength: 2048,
    });
    const jwk = publicKey.export({ format: 'jwk' });
    jwk.kid = 'key-1';
    jwk.alg = 'RS256';
    jwk.use = 'sig';
    let jwksRequests = 0;
    const jwksServer = createServer((request, response) => {
      jwksRequests++;
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ keys: [jwk] }));
    });
    const issuer = await listen(jwksServer);
    t.after(() => close(jwksServer));

    const resolver = await createIcebergRestOidcPrincipalResolver({
      issuer,
      audience: ['iceberg', 'catalog'],
      jwksUrl: `${issuer}/.well-known/jwks.json`,
      subjectClaim: 'user.id',
      rolesClaim: 'realm.roles',
      algorithms: ['RS256'],
      clockToleranceSeconds: 0,
      jwksCacheMaxAgeMs: 60_000,
    });
    const issue = async (claims, options = {}) => {
      const payload = { ...claims };
      if (options.issuer !== null) {
        payload.iss = options.issuer ?? issuer;
      }
      if (options.audience !== null) {
        payload.aud = options.audience ?? 'iceberg';
      }
      if (options.expiration !== null) {
        payload.exp = typeof options.expiration === 'number'
          ? options.expiration
          : Math.floor(Date.now() / 1000) + 300;
      }
      if (options.issuedAt !== null) {
        payload.iat = options.issuedAt ?? Math.floor(Date.now() / 1000);
      }
      return signedJwt(payload, {
        alg: options.algorithm ?? 'RS256',
        kid: options.kid ?? 'key-1',
      }, options.key ?? privateKey);
    };
    const request = (token) => new Request('https://catalog.invalid/v1', {
      headers: { authorization: `Bearer ${token}` },
    });

    const token = await issue({
      user: { id: 'alice' },
      realm: { roles: ['reader', 'catalog-admin', 'reader'] },
    });
    assert.deepEqual(await resolver(request(token)), {
      id: `${issuer}#alice`,
      roles: ['reader', 'catalog-admin'],
    });
    assert.deepEqual(await resolver(request(token)), {
      id: `${issuer}#alice`,
      roles: ['reader', 'catalog-admin'],
    });
    assert.equal(jwksRequests, 1);

    const withoutRoles = await issue({ user: { id: 'service-account' } });
    assert.deepEqual(await resolver(request(withoutRoles)), {
      id: `${issuer}#service-account`,
      roles: [],
    });

    const badTokens = [
      '',
      'not-a-token',
      await issue(
        { user: { id: 'alice' } },
        { issuer: 'https://wrong.invalid' },
      ),
      await issue({ user: { id: 'alice' } }, { audience: 'wrong-audience' }),
      await issue({ user: { id: 'alice' } }, { expiration: 1 }),
      await issue({ user: { id: 'alice' }, nbf: 4_102_444_800 }),
    ];
    for (const badToken of badTokens) {
      await assert.rejects(resolver(request(badToken)),
        hasCode('AUTHENTICATION_FAILED'));
    }

    const otherKey = generateKeyPairSync('rsa', { modulusLength: 2048 });
    const forged = await issue(
      { user: { id: 'alice' } },
      { key: otherKey.privateKey },
    );
    await assert.rejects(resolver(request(forged)),
      hasCode('AUTHENTICATION_FAILED'));

    const missingSubject = await issue({ realm: { roles: ['reader'] } });
    const emptySubject = await issue({ user: { id: '  ' } });
    const longSubject = await issue({ user: { id: 'x'.repeat(1025) } });
    const invalidRoles = [
      await issue({ user: { id: 'alice' }, realm: { roles: 'admin' } }),
      await issue({
        user: { id: 'alice' },
        realm: { roles: ['reader', 7] },
      }),
      await issue({ user: { id: 'alice' }, realm: { roles: [' '] } }),
      await issue({
        user: { id: 'alice' },
        realm: { roles: ['x'.repeat(1025)] },
      }),
      await issue({
        user: { id: 'alice' },
        realm: {
          roles: Array.from(
            { length: 257 },
            (_, index) => `role-${index}`,
          ),
        },
      }),
    ];
    for (const invalid of [
      missingSubject,
      emptySubject,
      longSubject,
      ...invalidRoles,
    ]) {
      await assert.rejects(resolver(request(invalid)),
        hasCode('AUTHENTICATION_FAILED'));
    }

    for (const header of [
      undefined,
      'Basic abc',
      'Bearer abc.def.ghi, extra',
    ]) {
      const headers = header ? { authorization: header } : {};
      await assert.rejects(
        resolver(new Request('https://catalog.invalid/v1', { headers })),
        hasCode('AUTHENTICATION_FAILED'),
      );
    }
    const oversized = 'a'.repeat(16 * 1024) + '.a.a';
    await assert.rejects(resolver(request(oversized)),
      hasCode('AUTHENTICATION_FAILED'));

    const wrongAlgorithm = await issue(
      { user: { id: 'alice' } },
      { algorithm: 'HS256', key: Buffer.from('test-hmac-secret') },
    );
    await assert.rejects(resolver(request(wrongAlgorithm)),
      hasCode('AUTHENTICATION_FAILED'));
  },
);

test('OIDC resolver verifies each supported public-key algorithm', async (t) => {
  const rsa = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const ec256 = generateKeyPairSync('ec', { namedCurve: 'prime256v1' });
  const ec384 = generateKeyPairSync('ec', { namedCurve: 'secp384r1' });
  const ec512 = generateKeyPairSync('ec', { namedCurve: 'secp521r1' });
  const ed25519 = generateKeyPairSync('ed25519');
  let ed448;
  try {
    ed448 = generateKeyPairSync('ed448');
  } catch (error) {
    if (error?.code !== 'ERR_OSSL_EVP_UNSUPPORTED_ALGORITHM') {
      throw error;
    }
  }
  const definitions = [
    { algorithm: 'RS256', kid: 'rs256', pair: rsa },
    { algorithm: 'RS384', kid: 'rs384', pair: rsa },
    { algorithm: 'RS512', kid: 'rs512', pair: rsa },
    { algorithm: 'PS256', kid: 'ps256', pair: rsa },
    { algorithm: 'PS384', kid: 'ps384', pair: rsa },
    { algorithm: 'PS512', kid: 'ps512', pair: rsa },
    { algorithm: 'ES256', kid: 'es256', pair: ec256 },
    { algorithm: 'ES384', kid: 'es384', pair: ec384 },
    { algorithm: 'ES512', kid: 'es512', pair: ec512 },
    { algorithm: 'EdDSA', kid: 'ed25519', pair: ed25519 },
    { algorithm: 'Ed25519', kid: 'ed25519-specific', pair: ed25519 },
    ...(ed448
      ? [
        { algorithm: 'EdDSA', kid: 'ed448', pair: ed448 },
        { algorithm: 'Ed448', kid: 'ed448-specific', pair: ed448 },
      ]
      : []),
  ];
  const jwks = {
    keys: definitions.map(({ algorithm, kid, pair }) => ({
      ...pair.publicKey.export({ format: 'jwk' }),
      alg: algorithm,
      kid,
      use: 'sig',
    })),
  };
  const jwksServer = createServer((request, response) => {
    response.writeHead(200, { 'content-type': 'application/json' });
    response.end(JSON.stringify(jwks));
  });
  const issuer = await listen(jwksServer);
  t.after(() => close(jwksServer));
  const resolver = await createIcebergRestOidcPrincipalResolver({
    issuer,
    audience: 'iceberg',
    jwksUrl: issuer + '/keys',
    algorithms: [...new Set(definitions.map(({ algorithm }) => algorithm))],
  });
  for (const { algorithm, kid, pair } of definitions) {
    const now = Math.floor(Date.now() / 1000);
    const token = signedJwt({
      iss: issuer,
      aud: 'iceberg',
      sub: kid,
      groups: [],
      exp: now + 300,
    }, { alg: algorithm, kid }, pair.privateKey);
    const principal = await resolver(new Request('https://catalog.invalid/v1', {
      headers: { authorization: 'Bearer ' + token },
    }));
    assert.deepEqual(principal, { id: issuer + '#' + kid, roles: [] });
  }
});

test('OIDC resolver rejects malformed compact JWTs before fetching keys',
  async (t) => {
    let jwksRequests = 0;
    const jwksServer = createServer((_request, response) => {
      jwksRequests++;
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ keys: [] }));
    });
    const issuer = await listen(jwksServer);
    t.after(() => close(jwksServer));
    const resolver = await createIcebergRestOidcPrincipalResolver({
      issuer,
      audience: 'iceberg',
      jwksUrl: issuer + '/keys',
      algorithms: ['RS256'],
    });
    const claims = {
      iss: issuer,
      aud: 'iceberg',
      exp: Math.floor(Date.now() / 1000) + 300,
    };
    const malformed = [
      'a.' + Buffer.from(JSON.stringify(claims)).toString('base64url') + '.AA',
      '_w.' + Buffer.from(JSON.stringify(claims)).toString('base64url') + '.AA',
      compactJwt([], claims),
      compactJwt({ alg: 'RS256', crit: [] }, claims),
      compactJwt({ alg: 'RS256', b64: true }, claims),
      compactJwt({ alg: 'RS256', kid: 7 }, claims),
      compactJwt({ alg: 'RS256', kid: '' }, claims),
      compactJwt({ alg: 7 }, claims),
      compactJwt({ kid: 'key-1' }, claims),
      compactJwt({ alg: 'none' }, claims),
      compactJwt({ alg: 'RS384' }, claims),
      compactJwt({ alg: 'RS256' }, []),
    ];

    for (const token of malformed) {
      await assert.rejects(
        resolver(new Request('https://catalog.invalid/v1', {
          headers: { authorization: 'Bearer ' + token },
        })),
        hasCode('AUTHENTICATION_FAILED'),
      );
    }
    assert.equal(jwksRequests, 0);
  },
);

test('OIDC resolver filters JWKS keys and rejects ambiguous matches',
  async (t) => {
    const { privateKey, publicKey } = generateKeyPairSync('rsa', {
      modulusLength: 2048,
    });
    const jwk = publicKey.export({ format: 'jwk' });
    const signingKey = {
      ...jwk,
      alg: 'RS256',
      kid: 'selected',
      use: 'sig',
      key_ops: ['verify'],
    };
    let keys = [
      { ...signingKey, use: 'enc' },
      { ...signingKey, alg: 'RS512' },
      { ...signingKey, kid: 7 },
      { ...signingKey, key_ops: 'verify' },
      { ...signingKey, key_ops: ['sign'] },
      { ...signingKey, d: 'private' },
      { ...signingKey, n: undefined },
      { ...signingKey, n: 7 },
      { ...signingKey, kty: 'EC' },
      { ...signingKey, kid: 'other' },
      signingKey,
    ];
    let jwksRequests = 0;
    const jwksServer = createServer((_request, response) => {
      jwksRequests++;
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ keys }));
    });
    const issuer = await listen(jwksServer);
    t.after(() => close(jwksServer));
    const options = {
      issuer,
      audience: 'iceberg',
      jwksUrl: issuer + '/keys',
      algorithms: ['RS256'],
      jwksCacheMaxAgeMs: 60_000,
    };
    const resolver = await createIcebergRestOidcPrincipalResolver(options);
    const claims = {
      iss: issuer,
      aud: 'iceberg',
      sub: 'alice',
      exp: Math.floor(Date.now() / 1000) + 300,
    };
    const request = (token) => new Request('https://catalog.invalid/v1', {
      headers: { authorization: 'Bearer ' + token },
    });
    const valid = signedJwt(claims, { alg: 'RS256', kid: 'selected' },
      privateKey);
    assert.deepEqual(await resolver(request(valid)), {
      id: issuer + '#alice',
      roles: [],
    });
    const missing = signedJwt(claims, { alg: 'RS256', kid: 'missing' },
      privateKey);
    await assert.rejects(resolver(request(missing)),
      hasCode('AUTHENTICATION_FAILED'));
    assert.equal(jwksRequests, 1);

    keys = [signingKey, { ...signingKey }];
    const ambiguousResolver = await createIcebergRestOidcPrincipalResolver(
      options,
    );
    const ambiguous = signedJwt(claims, { alg: 'RS256' }, privateKey);
    await assert.rejects(ambiguousResolver(request(ambiguous)),
      hasCode('SERVICE_UNAVAILABLE'));
    assert.equal(jwksRequests, 2);
  },
);

test('OIDC resolver reports invalid JWKS responses as unavailable',
  async (t) => {
    let responseStatus = 200;
    let responseBody = '{"keys":[]}';
    const jwksServer = createServer((_request, response) => {
      response.writeHead(responseStatus, {
        'content-type': 'application/json',
      });
      response.end(responseBody);
    });
    const issuer = await listen(jwksServer);
    t.after(() => close(jwksServer));
    const resolver = await createIcebergRestOidcPrincipalResolver({
      issuer,
      audience: 'iceberg',
      jwksUrl: issuer + '/keys',
      algorithms: ['RS256'],
    });
    const token = compactJwt({ alg: 'RS256', kid: 'key-1' }, {
      iss: issuer,
      aud: 'iceberg',
      exp: Math.floor(Date.now() / 1000) + 300,
    });
    const request = new Request('https://catalog.invalid/v1', {
      headers: { authorization: 'Bearer ' + token },
    });
    for (const response of [
      [503, '{"keys":[]}'],
      [200, 'not-json'],
      [200, '{}'],
      [200, '{"keys":[{"kty":"RSA"},null]}'],
    ]) {
      [responseStatus, responseBody] = response;
      await assert.rejects(resolver(request),
        hasCode('SERVICE_UNAVAILABLE'));
    }
  },
);

test('OIDC resolver validates configuration and reports unavailable JWKS',
  async () => {
    const valid = {
      issuer: 'https://issuer.invalid',
      audience: 'iceberg',
      jwksUrl: 'https://issuer.invalid/keys',
    };
    const invalidOptions = [
      null,
      {},
      { ...valid, issuer: '' },
      { ...valid, issuer: 'http://issuer.invalid' },
      { ...valid, issuer: 'http://user:pass@127.0.0.1' },
      { ...valid, issuer: 'https://issuer.invalid/?tenant=one' },
      { ...valid, audience: '' },
      { ...valid, audience: [] },
      { ...valid, audience: [''] },
      { ...valid, audience: ['iceberg', 1] },
      { ...valid, jwksUrl: 'http://issuer.invalid/keys' },
      { ...valid, jwksUrl: 'https://issuer.invalid/keys#fragment' },
      { ...valid, subjectClaim: '' },
      { ...valid, subjectClaim: 'user.id/name' },
      { ...valid, rolesClaim: 'x'.repeat(257) },
      { ...valid, algorithms: [] },
      { ...valid, algorithms: ['HS256'] },
      { ...valid, clockToleranceSeconds: -1 },
      { ...valid, clockToleranceSeconds: 121 },
      { ...valid, jwksCacheMaxAgeMs: 999 },
      { ...valid, jwksTimeoutMs: 120_001 },
    ];
    for (const options of invalidOptions) {
      await assert.rejects(
        createIcebergRestOidcPrincipalResolver(options),
        hasCode('INVALID_ARGUMENT'),
      );
    }

    const { privateKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
    const token = signedJwt({
      sub: 'alice',
      iss: 'http://127.0.0.1:1',
      aud: 'iceberg',
      exp: Math.floor(Date.now() / 1000) + 300,
      iat: Math.floor(Date.now() / 1000),
    }, { alg: 'RS256', kid: 'missing-key' }, privateKey);
    const resolver = await createIcebergRestOidcPrincipalResolver({
      issuer: 'http://127.0.0.1:1',
      audience: 'iceberg',
      jwksUrl: 'http://127.0.0.1:1/keys',
      algorithms: ['RS256'],
      jwksTimeoutMs: 100,
    });
    await assert.rejects(
      resolver(new Request('https://catalog.invalid/v1', {
        headers: { authorization: `Bearer ${token}` },
      })),
      hasCode('SERVICE_UNAVAILABLE'),
    );
  },
);
