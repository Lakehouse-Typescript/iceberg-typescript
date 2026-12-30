import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createS3StorageRequestSigner } from
  '../../../dist/catalog/server/s3-storage-signer.js';

const credentials = {
  accessKeyId: 'TESTACCESSKEY',
  secretAccessKey: 'test-secret-key',
  sessionToken: 'test-session-token',
  expiration: new Date(Date.now() + 60 * 60 * 1000),
};

function context(overrides = {}) {
  return {
    request: new Request('https://catalog.invalid/v1/sign'),
    tableLocation: 's3://records-bucket/events',
    signingRequest: {
      provider: 's3',
      method: 'GET',
      uri: 'https://s3.us-east-2.amazonaws.com/records-bucket/events/a.avro' +
        '?x-id=GetObject',
      headers: { range: ['bytes=0-7'] },
      region: 'us-east-2',
    },
    ...overrides,
  };
}

const hasCode = (code) => (error) => error?.icebergCode === code;

test('S3 signer signs scoped AWS requests and preserves inputs', async () => {
  const calls = [];
  const signer = createS3StorageRequestSigner({
    credentials: async (value) => {
      calls.push(value);
      return credentials;
    },
    region: async () => 'us-east-2',
  });
  const input = context();
  const signed = await signer(input);
  assert.equal(calls[0], input);
  assert.equal(signed.uri, input.signingRequest.uri);
  assert.equal(signed.cacheControl, 'no-cache');
  assert.match(signed.headers.authorization[0], /Credential=TESTACCESSKEY/u);
  assert.match(
    signed.headers.authorization[0],
    /\/us-east-2\/s3\/aws4_request/u,
  );
  assert.equal(signed.headers['x-amz-security-token'][0], 'test-session-token');
  assert.ok(signed.headers['x-amz-date'][0]);
  assert.equal(signed.headers.host, undefined);
  assert.equal(signed.headers.range[0], 'bytes=0-7');

  const virtual = await signer(context({
    signingRequest: {
      provider: 's3',
      method: 'GET',
      uri: 'https://records-bucket.s3.us-east-2.amazonaws.com/events/b.avro' +
        '?x-id=GetObject',
      headers: {},
      region: 'us-east-2',
    },
  }));
  assert.ok(virtual.headers.authorization);

  const china = await createS3StorageRequestSigner({
    credentials: () => credentials,
  })(context({
    signingRequest: {
      provider: 's3',
      method: 'GET',
      uri:
        'https://s3.cn-north-1.amazonaws.com.cn/records-bucket/events/c.avro' +
        '?x-id=GetObject',
      headers: {},
      region: 'cn-north-1',
    },
  }));
  assert.match(
    china.headers.authorization[0],
    /\/cn-north-1\/s3\/aws4_request/u,
  );
});

test('S3 signer supports path and virtual-host endpoints', async () => {
  const pathStyle = createS3StorageRequestSigner({
    credentials: () => credentials,
    endpoint: 'http://storage.invalid:9000/api/',
    pathStyle: true,
  });
  const pathResult = await pathStyle(context({
    signingRequest: {
      provider: 's3',
      method: 'PUT',
      uri: 'http://storage.invalid:9000/api/records-bucket/events/new.parquet' +
        '?x-id=PutObject',
      headers: { 'content-type': ['application/octet-stream'] },
      body: new Uint8Array([1, 2, 3]),
      region: 'us-east-2',
    },
  }));
  assert.ok(pathResult.headers.authorization);
  assert.equal(
    pathResult.headers['content-type'][0],
    'application/octet-stream',
  );

  const virtualStyle = createS3StorageRequestSigner({
    credentials: () => credentials,
    endpoint: new URL('https://storage.invalid'),
  });
  const virtualResult = await virtualStyle(context({
    signingRequest: {
      provider: 's3',
      method: 'DELETE',
      uri: 'https://records-bucket.storage.invalid/events/old.parquet' +
        '?x-id=DeleteObject',
      headers: {},
      region: 'us-east-2',
    },
  }));
  assert.ok(virtualResult.headers.authorization);
});

test('S3 signer validates methods, regions, paths and endpoints', async () => {
  const signer = createS3StorageRequestSigner({
    credentials: () => credentials,
  });
  const wrongRegionSigner = createS3StorageRequestSigner({
    credentials: () => credentials,
    region: 'us-east-2',
  });
  const checks = [
    [
      context({ signingRequest: {
        ...context().signingRequest,
        provider: 'azure',
      } }),
      'UNSUPPORTED_FEATURE',
    ],
    [
      context({ signingRequest: {
        ...context().signingRequest,
        method: 'POST',
      } }),
      'UNSUPPORTED_FEATURE',
    ],
    [
      context({ signingRequest: {
        ...context().signingRequest,
        uri: 'http://s3.us-east-2.amazonaws.com/records-bucket/events/a' +
          '?x-id=GetObject',
      } }),
      'ACCESS_DENIED',
    ],
    [
      context({ signingRequest: {
        ...context().signingRequest,
        uri: 'https://s3.us-east-2.amazonaws.com/other-bucket/events/a' +
          '?x-id=GetObject',
      } }),
      'ACCESS_DENIED',
    ],
    [
      context({ signingRequest: {
        ...context().signingRequest,
        uri: 'https://s3.us-east-2.amazonaws.com/records-bucket/events/' +
          '%2e%2e/private?x-id=GetObject',
      } }),
      'ACCESS_DENIED',
    ],
    [
      context({ signingRequest: {
        ...context().signingRequest,
        uri: 'https://s3.us-east-2.amazonaws.com/records-bucket/elsewhere/a' +
          '?x-id=GetObject',
      } }),
      'ACCESS_DENIED',
    ],
    [
      context({ signingRequest: {
        ...context().signingRequest,
        uri: 'https://s3.us-east-2.amazonaws.com/records-bucket/events/a' +
          '?x-id=PutObject',
      } }),
      'ACCESS_DENIED',
    ],
    [
      context({ signingRequest: {
        ...context().signingRequest,
        uri: 'https://user@s3.us-east-2.amazonaws.com/records-bucket/events/a' +
          '?x-id=GetObject',
      } }),
      'INVALID_ARGUMENT',
    ],
    [
      context({ signingRequest: {
        ...context().signingRequest,
        uri: 'https://s3.us-east-2.amazonaws.com/records-bucket/events/a' +
          '?x-id=GetObject#fragment',
      } }),
      'INVALID_ARGUMENT',
    ],
  ];
  for (const [value, code] of checks) {
    await assert.rejects(signer(value), hasCode(code));
  }
  await assert.rejects(wrongRegionSigner(context({
    signingRequest: {
      ...context().signingRequest,
      region: 'us-west-2',
    },
  })), hasCode('INVALID_ARGUMENT'));

  const custom = createS3StorageRequestSigner({
    credentials: () => credentials,
    endpoint: 'https://storage.invalid:9000/root',
    pathStyle: true,
  });
  await assert.rejects(custom(context({
    signingRequest: {
      ...context().signingRequest,
      uri: 'https://storage.invalid:9000/root/wrong-bucket/events/a' +
        '?x-id=GetObject',
    },
  })), hasCode('ACCESS_DENIED'));
  await assert.rejects(custom(context({
    signingRequest: {
      ...context().signingRequest,
      uri: 'https://unexpected.invalid:9000/root/records-bucket/events/a' +
        '?x-id=GetObject',
    },
  })), hasCode('ACCESS_DENIED'));
  await assert.rejects(
    createS3StorageRequestSigner({
      credentials: () => credentials,
      endpoint: 'ftp://storage.invalid',
    })(context()),
    hasCode('INVALID_ARGUMENT'),
  );
});

test('S3 signer validates headers and resolved credentials', async () => {
  const signer = createS3StorageRequestSigner({
    credentials: () => credentials,
  });
  const base = context().signingRequest;
  const headerCases = [
    { authorization: ['caller-value'] },
    { range: ['a', 'b'] },
    { Host: ['wrong.invalid'] },
    {
      host: ['s3.us-east-2.amazonaws.com'],
      HOST: ['s3.us-east-2.amazonaws.com'],
    },
  ];
  for (const headers of headerCases) {
    await assert.rejects(
      signer(context({ signingRequest: { ...base, headers } })),
      hasCode(headers.authorization ? 'ACCESS_DENIED' : 'INVALID_ARGUMENT'),
    );
  }
  await assert.rejects(
    createS3StorageRequestSigner({
      credentials: () => ({ accessKeyId: '', secretAccessKey: '' }),
    })(context()),
    hasCode('AUTHENTICATION_FAILED'),
  );
  await assert.rejects(
    createS3StorageRequestSigner({
      credentials: () => ({
        ...credentials,
        expiration: new Date(Date.now() - 1000),
      }),
    })(context()),
    hasCode('AUTHENTICATION_FAILED'),
  );
  await assert.rejects(
    createS3StorageRequestSigner({
      credentials: () => { throw new Error('credential lookup failed'); },
    })(context()),
    /credential lookup failed/u,
  );
  assert.throws(
    () => createS3StorageRequestSigner({ credentials: null }),
    hasCode('INVALID_ARGUMENT'),
  );

  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    signer(context({ request: new Request('https://catalog.invalid', {
      signal: controller.signal,
    }) })),
    (error) => error?.name === 'AbortError',
  );
  const abortDuringResolve = new AbortController();
  const abortingSigner = createS3StorageRequestSigner({
    credentials: () => {
      abortDuringResolve.abort();
      return credentials;
    },
  });
  await assert.rejects(
    abortingSigner(context({ request: new Request('https://catalog.invalid', {
      signal: abortDuringResolve.signal,
    }) })),
    (error) => error?.name === 'AbortError',
  );
});
