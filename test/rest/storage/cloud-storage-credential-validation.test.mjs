import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { BlobServiceClient } from '@azure/storage-blob';
import { DataLakeServiceClient } from '@azure/storage-file-datalake';
import {
  createAzureStorageCredentialVendor,
  createGcsStorageCredentialVendor,
} from '../../../dist/entrypoints/server.js';

const azurePrefix = 'abfss://lake@acct.dfs.core.windows.net/';
const azureLocation = azurePrefix + 'events';
const oneLakePrefix =
  'abfss://DemoWorkspace@westus-onelake.dfs.fabric.microsoft.com/';

function context(options = {}) {
  const headers = new Headers();
  if (options.delegation !== false) {
    headers.set('x-iceberg-access-delegation', 'vended-credentials');
  }
  return {
    request: new Request(
      options.url ?? 'https://catalog.invalid/v1/tables/events',
      { headers },
    ),
    identifier: { namespace: ['analytics'], name: 'events' },
    metadata: { location: options.location ?? 'gs://records-bucket/events' },
    access: options.access ?? 'read-write',
  };
}

function hasCode(code) {
  return (error) => error?.icebergCode === code;
}

test('GCS credential vending validates delegated scopes before token exchange',
  async () => {
    assert.throws(
      () => createGcsStorageCredentialVendor(null),
      hasCode('INVALID_ARGUMENT'),
    );
    const vendor = createGcsStorageCredentialVendor({ authClient: {} });
    assert.deepEqual(await vendor(context({ delegation: false })), []);

    const cases = [
      [{ access: 'admin' }, context()],
      [{ locations: () => [] }, context()],
      [{ locations: () => ['gs://records-bucket/../private'] }, context()],
      [{
        locations: () => ['gs://records-bucket/events?version=1'],
      }, context()],
    ];
    for (const [options, value] of cases) {
      const current = createGcsStorageCredentialVendor({
        authClient: {},
        ...options,
      });
      await assert.rejects(current(value), hasCode('INVALID_ARGUMENT'));
    }

    const manyBuckets = Array.from(
      { length: 11 },
      (_, index) => `gs://bucket-${String(index).padStart(2, '0')}/events`,
    );
    const bounded = createGcsStorageCredentialVendor({
      authClient: {},
      locations: () => manyBuckets,
    });
    await assert.rejects(bounded(context()), hasCode('INVALID_ARGUMENT'));
  },
);

test('retries Google default client loading after an initial failure', async (t) => {
  try {
    await import('google-auth-library');
  } catch {
    t.skip('google-auth-library is not installed');
    return;
  }
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-gcs-auth-retry-'));
  const previousCredentialsPath = process.env.GOOGLE_APPLICATION_CREDENTIALS;
  const missingCredentialsPath = join(directory, 'missing.json');
  const invalidCredentialsPath = join(directory, 'credentials.json');
  const vendor = createGcsStorageCredentialVendor();
  t.after(async () => {
    if (previousCredentialsPath === undefined) {
      delete process.env.GOOGLE_APPLICATION_CREDENTIALS;
    } else {
      process.env.GOOGLE_APPLICATION_CREDENTIALS = previousCredentialsPath;
    }
    await rm(directory, { recursive: true, force: true });
  });

  process.env.GOOGLE_APPLICATION_CREDENTIALS = missingCredentialsPath;
  let initialError;
  await assert.rejects(vendor(context()), (error) => {
    initialError = error;
    return true;
  });
  assert.match(initialError.message, /GOOGLE_APPLICATION_CREDENTIALS/u);

  await writeFile(invalidCredentialsPath, JSON.stringify({
    type: 'authorized_user',
    client_id: 'test-client',
    client_secret: 'test-secret',
  }));
  process.env.GOOGLE_APPLICATION_CREDENTIALS = invalidCredentialsPath;
  await assert.rejects(vendor(context()), (error) =>
    error.message !== initialError.message &&
    !error.message.includes(missingCredentialsPath));
});

test('Azure credential vending validates account roots and OneLake scope',
  async () => {
    assert.throws(
      () => createAzureStorageCredentialVendor(null),
      hasCode('INVALID_ARGUMENT'),
    );
    for (const durationSeconds of [59, 604_501, 1.5]) {
      assert.throws(
        () => createAzureStorageCredentialVendor({ durationSeconds }),
        hasCode('INVALID_ARGUMENT'),
      );
    }

    const notRequested = createAzureStorageCredentialVendor();
    assert.deepEqual(
      await notRequested(context({
        delegation: false,
        location: azureLocation,
      })),
      [],
    );

    const cases = [
      [
        { access: 'admin' },
        context({ location: azureLocation }),
      ],
      [
        { locations: () => [] },
        context({ location: azureLocation }),
      ],
      [
        { locations: () => ['s3://records-bucket/events'] },
        context(),
      ],
      [
        { locations: () => [azurePrefix + 'a/../b'] },
        context(),
      ],
      [
        { locations: () => [
          azurePrefix + 'a/b',
          azurePrefix + 'c/d',
        ] },
        context(),
      ],
      [{
        durationSeconds: 3601,
        locations: () => [oneLakePrefix + 'Lake.Lakehouse/Tables/events'],
      }, context()],
      [{
        locations: () => [oneLakePrefix + 'workspace'],
      }, context()],
    ];
    for (const [options, value] of cases) {
      const vendor = createAzureStorageCredentialVendor({
        tokenCredential: {},
        ...options,
      });
      await assert.rejects(vendor(value), hasCode('INVALID_ARGUMENT'));
    }
  },
);

test('Azure credentials run for refresh requests and validate resolved settings',
  async () => {
    const calls = [];
    const vendor = createAzureStorageCredentialVendor({
      tokenCredential(value) {
        calls.push(['credential', value]);
        return {};
      },
      access(value) {
        calls.push(['access', value]);
        return 'read-only';
      },
      locations(value) {
        calls.push(['locations', value]);
        return [azureLocation, azureLocation + '/metadata'];
      },
      endpoint(value) {
        calls.push(['endpoint', value]);
        return 'http://storage.invalid';
      },
    });
    const refresh = context({
      delegation: false,
      location: azureLocation,
      url: 'https://catalog.invalid/v1/namespaces/analytics/tables/' +
        'events/credentials/',
      access: 'read-only',
    });
    await assert.rejects(vendor(refresh), hasCode('INVALID_ARGUMENT'));
    assert.deepEqual(calls.map(([name]) => name), [
      'access', 'locations', 'credential', 'endpoint',
    ]);
    assert.ok(calls.every(([, value]) => value === refresh));

    const insecureEndpoint = createAzureStorageCredentialVendor({
      tokenCredential: {},
      endpoint: 'http://storage.invalid',
    });
    await assert.rejects(
      insecureEndpoint(context({ location: azureLocation })),
      hasCode('INVALID_ARGUMENT'),
    );

    const aborted = new AbortController();
    aborted.abort(new Error('cancelled'));
    const cancelled = context({ location: azureLocation });
    cancelled.request = new Request(cancelled.request.url, {
      headers: cancelled.request.headers,
      signal: aborted.signal,
    });
    await assert.rejects(
      createAzureStorageCredentialVendor({ tokenCredential: {} })(cancelled),
      /cancelled/,
    );
  },
);

test('Azure SDK failures are returned as service errors', async () => {
  const vendor = createAzureStorageCredentialVendor({
    tokenCredential: {
      async getToken() {
        throw new Error('credential denied');
      },
    },
  });
  await assert.rejects(
    vendor(context({ location: azureLocation })),
    hasCode('SERVICE_UNAVAILABLE'),
  );
});

test('Azure vendors issue scoped Blob and OneLake SAS credentials', async (t) => {
  const delegationKey = {
    signedObjectId: '00000000-0000-0000-0000-000000000001',
    signedTenantId: '00000000-0000-0000-0000-000000000002',
    signedStartsOn: new Date(Date.now() - 300_000),
    signedExpiresOn: new Date(Date.now() + 3_600_000),
    signedService: 'b',
    signedVersion: '2020-12-06',
    value: Buffer.alloc(32, 7).toString('base64'),
  };
  const blobRequests = [];
  const dataLakeRequests = [];
  t.mock.method(
    BlobServiceClient.prototype,
    'getUserDelegationKey',
    async (...args) => {
      blobRequests.push(args);
      return delegationKey;
    },
  );
  t.mock.method(
    DataLakeServiceClient.prototype,
    'getUserDelegationKey',
    async (...args) => {
      dataLakeRequests.push(args);
      return delegationKey;
    },
  );

  const blobContext = context({
    location: azureLocation,
    access: 'read-only',
  });
  const [blobCredential] = await createAzureStorageCredentialVendor({
    locations: () => [azureLocation, azureLocation + '/metadata'],
    endpoint: () => 'https://storage.invalid',
  })(blobContext);
  assert.equal(blobCredential.prefix, azurePrefix + 'events/');
  assert.match(blobCredential.config['adls.sas-token.acct'], /sp=re/);
  assert.equal(
    blobCredential.config['adls.sas-token.acct'],
    blobCredential.config['adls.sas-token.acct.dfs.core.windows.net'],
  );
  assert.equal(blobRequests.length, 1);
  assert.equal(blobRequests[0][2].abortSignal, blobContext.request.signal);

  const oneLakeLocation =
    oneLakePrefix + 'Lake.Lakehouse/Tables/events';
  const [oneLakeCredential] = await createAzureStorageCredentialVendor({
    tokenCredential: {},
  })(context({ location: oneLakeLocation, access: 'read-only' }));
  assert.equal(
    oneLakeCredential.prefix,
    oneLakeLocation + '/',
  );
  assert.match(oneLakeCredential.config['adls.sas-token.onelake'], /sp=rl/);
  assert.match(oneLakeCredential.config['adls.sas-token.onelake'], /sdd=3/);
  assert.equal(dataLakeRequests.length, 1);
});

test('Azure credential issuance preserves abort errors from SAS requests', async (
  t,
) => {
  const controller = new AbortController();
  const cancelled = new Error('credential request cancelled');
  const value = context({ location: azureLocation });
  value.request = new Request(value.request.url, {
    headers: value.request.headers,
    signal: controller.signal,
  });
  t.mock.method(
    BlobServiceClient.prototype,
    'getUserDelegationKey',
    async (_startsOn, _expiresOn, { abortSignal }) => {
      assert.equal(abortSignal, value.request.signal);
      controller.abort(cancelled);
      throw cancelled;
    },
  );

  await assert.rejects(
    createAzureStorageCredentialVendor({ tokenCredential: {} })(value),
    (error) => error === cancelled,
  );
});

test('GCS forwards a custom token source and its refreshed expiry', async (t) => {
  const sdk = await import('google-auth-library').catch(() => undefined);
  if (!sdk) {
    t.skip('google-auth-library is not installed');
    return;
  }
  const expires = Date.now() + 600_000;
  const source = {
    credentials: {},
    async getAccessToken() {
      this.credentials.expiry_date = expires;
      return { token: 'source' };
    },
  };
  t.mock.method(sdk.DownscopedClient.prototype, 'getAccessToken',
    async function exchange() {
      assert.ok(this.authClient instanceof sdk.AuthClient);
      assert.equal((await this.authClient.getAccessToken()).token, 'source');
      assert.equal(this.authClient.credentials.expiry_date, expires);
      return { token: 'scoped', expirationTime: expires };
    });
  const vendor = createGcsStorageCredentialVendor({ authClient: source });
  const [credential] = await vendor(context());
  assert.equal(credential.config['gcs.oauth2.token'], 'scoped');
});
