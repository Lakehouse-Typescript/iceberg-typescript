import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { buffer } from 'node:stream/consumers';
import { after, test } from 'node:test';
import {
  storage as azureStorage,
} from '../test/storage/azure-file-io-fixture.mjs';
import { storage as gcsStorage } from '../test/storage/gcs-file-io-fixture.mjs';
import { storage as s3Storage } from '../test/storage/s3-file-io-fixture.mjs';
import { catalogConsumer } from './catalog-guide-fixture.mjs';

const {
  createMetadata, parseIcebergJson, stringifyIcebergJson, runGuide, close,
} = await catalogConsumer('cloud-catalogs.md', [
  '@aws-sdk/client-s3',
  '@aws-sdk/credential-provider-node',
  '@smithy/hash-node',
  '@smithy/protocol-http',
  '@smithy/signature-v4',
  'google-auth-library@11.3.4',
]);
after(close);

const exactLong = 9_007_199_254_740_993n;
const oneLakeDfs = 'onelake.dfs.fabric.microsoft.com';
const entraTokenPath = '/cloud-fixture/oauth2/v2.0/token';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

async function catalogServer(t, settings, store) {
  const { root, warehouse, prefix, location, id, credentials } = settings;
  const base = root + '/v1';
  const encodedPrefix = prefix.split('/').map(encodeURIComponent).join('/');
  const route = base + '/' + encodedPrefix;
  const tables = route + '/namespaces/' + id.namespace[0] + '/tables';
  const table = tables + '/' + id.name;
  const metadata = createMetadata(location, schema, { formatVersion: 2 });
  const requests = [];
  let version = 1;
  let created = false;
  let googleGrants = 0;
  const envelope = () => ({
    metadata,
    'metadata-location': location + '/metadata/v' + version + '.json',
  });
  const server = createServer(async (request, reply) => {
    const url = new URL(request.url, 'http://catalog.invalid');
    const { method, headers } = request;
    const send = (body, status = 200) => reply.writeHead(status, {
      'Content-Type': 'application/json',
    }).end(stringifyIcebergJson(body));

    if (settings.adc && url.pathname.startsWith('/computeMetadata/v1')) {
      reply.setHeader('Metadata-Flavor', 'Google');
      if (url.pathname.endsWith('/service-accounts/default/token')) {
        return send({
          access_token: 'google-application-token-' + ++googleGrants,
          token_type: 'Bearer',
          expires_in: 60,
        });
      }
      return send({});
    }
    if (url.pathname === entraTokenPath) {
      const form = new URLSearchParams((await buffer(request)).toString());
      if (
        form.get('grant_type') !== 'client_credentials' ||
        form.get('scope') !== 'https://storage.azure.com/.default' ||
        form.get('client_id') !== 'fabric-fixture' ||
        form.get('client_secret') !== 'fabric-fixture-secret'
      ) {
        return send({ error: 'invalid_request' }, 400);
      }
      return send({
        access_token: 'fabric-storage-token',
        token_type: 'Bearer',
        expires_in: 3600,
      });
    }
    requests.push({ method, url, headers });
    if (url.pathname === base + '/config') {
      if (url.searchParams.get('warehouse') !== warehouse) {
        return send({ error: { message: 'Unexpected warehouse' } }, 400);
      }
      return send({ overrides: { prefix } });
    }
    if (url.pathname === table + '/credentials') {
      return send({ 'storage-credentials': credentials.fresh() });
    }
    if (url.pathname === tables) {
      if (method === 'POST') {
        created = true;
        await buffer(request);
        return send(envelope());
      }
      return send({ identifiers: created ? [id] : [] });
    }
    if (url.pathname === table && created) {
      if (method === 'POST') {
        const commit = parseIcebergJson((await buffer(request)).toString());
        const snapshot = commit.updates.find(
          ({ action }) => action === 'add-snapshot',
        )?.snapshot;
        if (!snapshot || store.files.size < 3) {
          return send({ error: { message: 'Missing snapshot files' } }, 400);
        }
        metadata.snapshots.push(snapshot);
        metadata['last-sequence-number'] = snapshot['sequence-number'];
        metadata['current-snapshot-id'] = snapshot['snapshot-id'];
        metadata.refs = {
          main: { type: 'branch', 'snapshot-id': snapshot['snapshot-id'] },
        };
        version++;
        return send(envelope());
      }
      return send({
        ...envelope(),
        'storage-credentials': credentials.load(),
      });
    }
    return send({ error: { message: 'Unknown route', code: 404 } }, 404);
  }).listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => {
    server.close(resolve);
    server.closeAllConnections();
  }));
  return {
    requests,
    endpoint: 'http://127.0.0.1:' + server.address().port,
    get snapshotCount() { return metadata.snapshots.length; },
  };
}

function setupScript(endpoint, storage, provider, host) {
  return `
    import { RestCatalog as FixtureClient } from 'iceberg-typescript/rest';

    const connectFixture = FixtureClient.connect.bind(FixtureClient);
    FixtureClient.connect = (address, options) => {
      if (new URL(address).hostname !== ${JSON.stringify(host)}) {
        throw new Error('Unexpected managed catalog endpoint');
      }
      return connectFixture(address, {
        ...options,
        ${provider}: {
          ...options.${provider},
          ...${JSON.stringify(storage)},
        },
        fetch(url, request) {
          const fixture = ${JSON.stringify(endpoint)};
          const target = new URL(url.pathname + url.search, fixture);
          return fetch(target, request);
        },
      });
    };
  `;
}

async function runCloudGuide(t, settings, storage, options) {
  const service = await catalogServer(t, settings, storage);
  const { heading, host, id, provider, environment } = settings;
  const args = {
    env: {
      ICEBERG_WAREHOUSE: settings.warehouse,
      ...environment,
      ...(settings.adc && {
        GOOGLE_APPLICATION_CREDENTIALS: '',
        GOOGLE_CLOUD_PROJECT: 'fixture-project',
        GCE_METADATA_HOST: new URL(service.endpoint).host,
      }),
    },
    beforeConnect: setupScript(service.endpoint, options, provider, host),
  };
  const table = JSON.stringify(id);
  const afterConnect = `
    const inputSchema = ${JSON.stringify(schema)};
    await catalog.createTable(${table}, inputSchema, {
      properties: { 'format-version': '2' },
    });
    await catalog.append(${table}, [{ id: ${exactLong}n }]);
  `;
  for (const stdout of [
    await runGuide(heading, id, { ...args, afterConnect }),
    await runGuide(heading, id, args),
  ]) {
    assert.ok(stdout.includes('Table: ' + id.name), stdout);
    assert.ok(stdout.includes('Iceberg version: 2'), stdout);
    assert.ok(stdout.includes(String(exactLong) + 'n'), stdout);
  }
  assert.equal(service.snapshotCount, 1);
  assert.ok(storage.requests.some(({ method }) => method === 'GET'));
  assert.ok(service.requests.some(({ method }) => method === 'POST'));
  return service.requests;
}

const events = (namespace) => ({ namespace: [namespace], name: 'events' });

const glueWarehouses = ['123456789012', '123456789012:s3tablescatalog/sandbox'];
for (const warehouse of glueWarehouses) {
  test('AWS Glue quickstart with warehouse ' + warehouse, async (t) => {
    const storage = await s3Storage(t);
    const location = 's3://warehouse/events';
    const vended = () => [{
      prefix: location + '/',
      config: {
        's3.access-key-id': 'lake-formation-fixture',
        's3.secret-access-key': 'lake-formation-secret',
        's3.session-token': 'lake-formation-token',
      },
    }];
    const requests = await runCloudGuide(t, {
      heading: 'AWS Glue',
      host: 'glue.us-east-1.amazonaws.com',
      warehouse,
      prefix: 'catalogs/' + warehouse,
      root: '/iceberg',
      location,
      id: events('analytics'),
      credentials: { fresh: vended, load: vended },
      provider: 's3',
      environment: {
        AWS_ACCESS_KEY_ID: 'aws-fixture-id',
        AWS_SECRET_ACCESS_KEY: 'aws-fixture-secret',
        AWS_SESSION_TOKEN: '',
        ICEBERG_AWS_REGION: 'us-east-1',
      },
    }, storage, { endpoint: storage.uri, pathStyle: true });
    for (const { headers } of requests) {
      const signature = /aws-fixture-id.*\/glue\/aws4_request/;
      assert.match(headers.authorization, signature);
    }
    assert.ok(requests.some(({ headers }) =>
      headers['x-iceberg-access-delegation'] === 'vended-credentials',
    ));
    for (const { headers } of storage.requests) {
      assert.match(headers.authorization, /lake-formation-fixture.*\/s3\//);
      assert.equal(headers['x-amz-security-token'], 'lake-formation-token');
    }
  });
}

for (const [warehouse, mode] of [
  ['bl://projects/proj/catalogs/sandbox', 'vended'],
  ['gs://warehouse', 'end-user'],
]) {
  test('Google BigLake quickstart with ' + mode + ' access', async (t) => {
    const storage = await gcsStorage(t);
    const location = 'gs://warehouse/events';
    const vended = () => mode === 'vended' ? [{
      prefix: location + '/',
      config: { 'gcs.oauth2.token': 'gcs-downscoped-token' },
    }] : [];
    const packaged = Boolean(process.env.ICEBERG_CATALOG_ARCHIVE);
    const adc = mode === 'vended' && packaged;
    const requests = await runCloudGuide(t, {
      heading: 'Google BigLake',
      host: 'biglake.googleapis.com',
      warehouse,
      prefix: 'projects/proj/catalogs/sandbox',
      root: '/iceberg/v1/restcatalog',
      location,
      id: events('analytics'),
      credentials: { fresh: vended, load: vended },
      provider: 'gcs',
      adc,
      environment: {
        ICEBERG_BILLING_PROJECT: 'billing-project',
        ICEBERG_TOKEN: adc ? '' : 'google-access-token',
        ICEBERG_BIGLAKE_ACCESS: mode,
      },
    }, storage, { endpoint: storage.endpoint });
    const catalogTokens = new Set();
    for (const { headers } of requests) {
      if (adc) {
        assert.match(
          headers.authorization,
          /^Bearer google-application-token-/,
        );
        catalogTokens.add(headers.authorization);
      } else {
        assert.equal(headers.authorization, 'Bearer google-access-token');
      }
      assert.equal(headers['x-goog-user-project'], 'billing-project');
      assert.equal(
        headers['x-iceberg-access-delegation'],
        mode === 'vended' ? 'vended-credentials' : undefined,
      );
    }
    if (adc) {
      assert.ok(catalogTokens.size > 1, 'Expected ADC to refresh the token');
    }
    for (const { headers } of storage.requests) {
      assert.equal(headers.authorization, mode === 'vended'
        ? 'Bearer gcs-downscoped-token'
        : 'Bearer google-access-token');
    }
  });
}

test('Fabric OneLake quickstart renews a scoped SAS before using Blob storage', async (t) => {
  const storage = await azureStorage(t);
  const workspace = 'DemoWorkspace';
  const directory = 'Example.Lakehouse/Tables/dbo/events';
  const location = 'abfss://' + workspace + '@' + oneLakeDfs + '/' + directory;
  const warehouse = workspace + '/Example.Lakehouse';
  const vended = (signature, expiry) => [{
    prefix: 'https://' + oneLakeDfs + '/' + workspace + '/' + directory,
    config: {
      ['adls.sas-token.' + oneLakeDfs]: 'sp=rwd&sig=' + signature,
      'expiration-time': expiry,
    },
  }];
  const requests = await runCloudGuide(t, {
    heading: 'Microsoft Fabric OneLake',
    host: 'onelake.table.fabric.microsoft.com',
    warehouse,
    prefix: warehouse,
    root: '/iceberg',
    location,
    id: events('dbo'),
    credentials: {
      load: () => vended('expired', '1'),
      fresh: () => vended('fresh', String(Date.now() + 60_000)),
    },
    provider: 'azure',
    environment: {
      ICEBERG_TOKEN: '',
      ICEBERG_OAUTH_TOKEN_URL:
        'https://login.microsoftonline.com' + entraTokenPath,
      ICEBERG_CLIENT_ID: 'fabric-fixture',
      ICEBERG_CLIENT_SECRET: 'fabric-fixture-secret',
    },
  }, storage, { endpoints: { [oneLakeDfs]: storage.endpoint } });
  assert.ok(requests.some(({ url }) => url.pathname.endsWith('/credentials')));
  for (const { headers } of requests) {
    assert.equal(headers.authorization, 'Bearer fabric-storage-token');
  }
  for (const { target, headers } of storage.requests) {
    assert.equal(headers.authorization, undefined);
    assert.ok(target.includes('/' + workspace + '/' + directory + '/'));
    const url = new URL(target, storage.endpoint);
    assert.equal(url.searchParams.get('sig'), 'fresh');
  }
});
