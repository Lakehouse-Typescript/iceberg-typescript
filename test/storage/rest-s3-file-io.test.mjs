import assert from 'node:assert/strict';
import { test } from 'node:test';
import { inspect } from 'node:util';
import {
  RestCatalog,
  createMetadata,
  parseIcebergJson,
} from '../../dist/index.js';
import { createS3FileIO } from '../../dist/entrypoints/s3.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import {
  catalogRoute,
  fullPart,
  id,
  response,
  schema,
  storage,
  vendor,
} from './s3-file-io-fixture.mjs';

const endpoint = 'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan';

const objectPath = 's3://warehouse/events/data/rows.avro';

const secondPath = 's3://warehouse/events/other/rows.avro';

const thirdPath = 's3://warehouse/events/sibling/rows.avro';

const snapshotId = 9_007_199_254_740_993n;

function catalogFixture(store, paths = [objectPath], format = 'avro') {
  const metadata = createMetadata('s3://warehouse/events', schema, {
    formatVersion: 2,
  });
  metadata['current-snapshot-id'] = snapshotId;
  metadata['last-sequence-number'] = 1n;
  metadata.snapshots = [
    {
      'snapshot-id': snapshotId,
      'sequence-number': 1n,
      'timestamp-ms': 1,
      'manifest-list': 's3://warehouse/events/metadata/list.avro',
    },
  ];
  const tasks = paths.map((path, index) => {
    const rows = [{ id: BigInt(index + 1) }];
    const bytes =
      format === 'parquet'
        ? encodeParquet(schema, rows)
        : encodeRows(schema, rows);
    store.files.set(path.replace('s3://', '/'), Buffer.from(bytes));
    return {
      'data-file': {
        'file-path': path,
        'file-format': format,
        'file-size-in-bytes': bytes.length,
        'record-count': 1,
        content: 'data',
        partition: [],
        'spec-id': 0,
      },
    };
  });
  return { metadata, tasks };
}

test('REST keeps catalog credentials private during S3 reads', async (t) => {
  const store = await storage(t);
  const { metadata, tasks } = catalogFixture(store);
  const credentials = vendor('s3', 'catalog-storage-key').config;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    s3: { endpoint: store.uri, pathStyle: true },
    properties: {
      's3.secret-access-key': credentials['s3.secret-access-key'],
      'gcs.oauth2.token': 'catalog-gcs-token',
    },
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return response({
          defaults: {
            's3.access-key-id': credentials['s3.access-key-id'],
            'adls.sas-token.fixture': 'catalog-sas-token',
            'adls.token': 'catalog-azure-token',
          },
          overrides: {
            's3.session-token': credentials['s3.session-token'],
            'client.region': 'us-east-1',
          },
          endpoints: [endpoint],
        });
      }
      if (url.pathname === catalogRoute) {
        return response({ metadata });
      }
      assert.equal(url.pathname, catalogRoute + '/plan');
      return response({ status: 'completed', 'file-scan-tasks': tasks });
    },
  });
  assert.deepEqual(catalog.properties, { 'client.region': 'us-east-1' });
  assert.doesNotMatch(
    inspect(catalog),
    /catalog-(storage-key|gcs-token|sas-token|azure-token)|fixture-secret/,
  );
  assert.deepEqual(await Array.fromAsync(catalog.scan(id)), [{ id: 1n }]);
  assert.ok(store.requests.length > 0);
  for (const { headers } of store.requests) {
    assert.equal(
      headers['x-amz-security-token'], credentials['s3.session-token'],
    );
  }
});

test(
  'REST S3 refreshes credentials between multipart parts and completes the file before publishing',
  async (t) => {
    const store = await storage(t);
    const location = 's3://warehouse/events';
    const shape = {
      ...schema,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'message', type: 'string', required: true },
      ],
    };
    const metadata = createMetadata(location, shape, {
      formatVersion: 2,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      },
    });
    let metadataLocation = location + '/metadata/v1.json';
    let refreshes = 0;
    let commits = 0;
    store.controls.afterPart = (part) => {
      if (part === 1) {
        store.expiredTokens.add('original-token');
      }
    };
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      s3: {
        endpoint: store.uri,
        pathStyle: true,
        multipart: { partSizeBytes: fullPart },
      },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        if (url.pathname === catalogRoute + '/credentials') {
          refreshes++;
          return response({
            'storage-credentials': [vendor(location + '/', 'renewed')],
          });
        }
        assert.equal(url.pathname, catalogRoute);
        if (request.method === 'POST') {
          commits++;
          assert.equal(store.uploads.size, 0);
          assert.equal(
            [...store.files.keys()].filter((path) => path.endsWith('.parquet'))
              .length,
            1,
          );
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
          metadataLocation = location + '/metadata/v2.json';
        }
        return response({
          metadata,
          'metadata-location': metadataLocation,
          'storage-credentials': [vendor(location + '/', 'original')],
        });
      },
    });
    function* rows() {
      for (let id = 0; id <= 200_000; id++) {
        yield { id, message: 'x'.repeat(100) };
      }
    }
    assert.equal(
      (await catalog.append(id, rows())).metadataLocation,
      location + '/metadata/v2.json',
    );
    assert.equal(commits, 1);
    assert.equal(refreshes, 1);
    assert.deepEqual(
      store.requests
        .filter(({ partNumber }) => partNumber === 2)
        .map(({ headers }) => headers['x-amz-security-token']),
      ['original-token', 'renewed-token'],
    );
    const values = [99_999, 100_000, 199_999, 200_000];
    const found = await Array.fromAsync(
      catalog.scan(id, {
        columns: ['id'],
        where: { op: 'in', column: 'id', values },
      }),
    );
    assert.deepEqual(
      found,
      values.map((id) => ({ id })),
    );
  },
);

test(
  'REST S3 scans select the longest credential prefix and refresh an expired scope',
  async (t) => {
    const store = await storage(t);
    const paths = [objectPath, secondPath, thirdPath].map((path) =>
      path.replace('.avro', '.parquet'),
    );
    const { metadata, tasks } = catalogFixture(store, paths, 'parquet');
    store.expiredTokens.add('expired-on-server-token');
    let refreshes = 0;
    const vendorCredentials = [
      vendor('s3', 'warehouse'),
      vendor(paths[0].replace('s3://', 's3a://'), 'expired', {
        's3.session-token-expires-at-ms': '1',
      }),
      vendor(paths[1], 'expired-on-server'),
    ];
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      s3: { endpoint: store.uri, pathStyle: true },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: [endpoint] });
        }
        if (url.pathname === catalogRoute) {
          assert.equal(
            request.headers.get('x-iceberg-access-delegation'),
            'vended-credentials,remote-signing',
          );
          return response({
            metadata,
            config: {
              token: 'table-token',
              's3.endpoint': store.uri,
              'client.region': 'us-west-2',
              ...vendor('s3', 'fallback').config,
            },
          });
        }
        assert.equal(
          request.headers.get('authorization'),
          'Bearer table-token',
        );
        if (url.pathname === catalogRoute + '/plan') {
          assert.equal(
            request.headers.get('x-iceberg-access-delegation'),
            'vended-credentials,remote-signing',
          );
          return response({
            status: 'completed',
            'plan-id': 's3-plan',
            'file-scan-tasks': tasks,
            'storage-credentials': vendorCredentials,
          });
        }
        assert.equal(url.pathname, catalogRoute + '/credentials');
        assert.equal(url.searchParams.get('planId'), 's3-plan');
        refreshes++;
        return response({
          'storage-credentials': [
            refreshes === 1
              ? vendor('s3a://warehouse/events/data/', 'renewed')
              : vendor('s3://warehouse/events/other/', 'renewed-on-server'),
          ],
        });
      },
    });
    assert.deepEqual(await Array.fromAsync(catalog.scan(id)), [
      { id: 1n },
      { id: 2n },
      { id: 3n },
    ]);
    assert.equal(refreshes, 2);
    assert.deepEqual(
      store.requests.map((item) => item.headers['x-amz-security-token']),
      [
        'renewed-token',
        'expired-on-server-token',
        'renewed-on-server-token',
        'warehouse-token',
      ],
    );
    assert.ok(
      store.requests.every(
        ({ method, headers }) =>
          method === 'GET' && typeof headers.range === 'string',
      ),
    );
    assert.ok(
      store.requests.every((item) =>
        /\/us-west-2\/s3\/aws4_request/.test(item.headers.authorization),
      ),
    );
  },
);

test(
  'REST S3 reuses a catalog connection with newly vended credentials on every scan',
  async (t) => {
    const store = await storage(t);
    const { metadata, tasks } = catalogFixture(store);
    let scans = 0;
    const connect = () =>
      RestCatalog.connect('http://catalog.invalid', {
        s3: { endpoint: store.uri, pathStyle: true },
        async fetch(url) {
          if (url.pathname === '/v1/config') {
            return response({ endpoints: [endpoint] });
          }
          if (url.pathname === catalogRoute) {
            return response({ metadata });
          }
          assert.equal(url.pathname, catalogRoute + '/plan');
          return response({
            status: 'completed',
            'file-scan-tasks': tasks,
            'storage-credentials': [vendor('s3', 'scan-' + ++scans)],
          });
        },
      });
    const catalog = await connect();
    for (let index = 0; index < 5; index++) {
      assert.deepEqual(await Array.fromAsync(catalog.scan(id)), [{ id: 1n }]);
    }
    const firstPorts = store.requests.map(({ port }) => port);
    assert.equal(new Set(firstPorts).size, 1);
    assert.deepEqual(await Array.fromAsync((await connect()).scan(id)), [
      { id: 1n },
    ]);
    assert.notEqual(store.requests.at(-1).port, firstPorts[0]);
    assert.deepEqual(
      store.requests.map(({ headers }) => headers['x-amz-security-token']),
      Array.from({ length: 6 }, (_, index) => `scan-${index + 1}-token`),
    );
  },
);

test(
  'REST S3 delegates object signing and keeps the request on the configured object',
  async (t) => {
    const store = await storage(t);
    const { metadata, tasks } = catalogFixture(store);
    let changeTarget = false;
    let signs = 0;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      s3: { endpoint: store.uri, pathStyle: true },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: [endpoint] });
        }
        if (url.pathname === catalogRoute) {
          return response({
            metadata,
            config: {
              's3.remote-signing-enabled': 'true',
              token: 'table-token',
              'client.region': 'us-east-1',
            },
            'remote-signing-config': {
              properties: { tenant: 'test' },
              headers: { 'X-Signer-Scope': ['allow'] },
            },
          });
        }
        if (url.pathname === catalogRoute + '/plan') {
          return response({ status: 'completed', 'file-scan-tasks': tasks });
        }
        assert.equal(url.pathname, catalogRoute + '/sign');
        assert.equal(
          request.headers.get('authorization'),
          'Bearer table-token',
        );
        assert.equal(request.headers.get('x-signer-scope'), 'allow');
        const body = parseIcebergJson(request.body);
        assert.equal(body.method, 'GET');
        assert.equal(body.region, 'us-east-1');
        assert.equal(body.provider, 's3');
        assert.deepEqual(body.properties, { tenant: 'test' });
        assert.equal(new URL(body.uri).origin, store.uri);
        assert.ok(
          !Object.keys(body.headers).some(
            (name) => name.toLowerCase() === 'authorization',
          ),
        );
        signs++;
        return response({
          uri: changeTarget
            ? body.uri.replace('rows.avro', 'elsewhere.avro')
            : body.uri,
          headers: { Authorization: ['delegated-test-signature'] },
        });
      },
    });
    assert.deepEqual(await Array.fromAsync(catalog.scan(id)), [{ id: 1n }]);
    assert.equal(
      store.requests[0].headers.authorization,
      'delegated-test-signature',
    );
    changeTarget = true;
    await assert.rejects(
      Array.fromAsync(catalog.scan(id)),
      /Remote signing changed the S3 object path/,
    );
    assert.equal(signs, 2);
    assert.equal(store.requests.length, 1);
  },
);

test(
  'delegated S3 writes sign the create-only condition without sending file bytes to the signer',
  async (t) => {
    const store = await storage(t);
    const io = createS3FileIO({
      endpoint: store.uri,
      pathStyle: true,
      async signStorageRequest(request) {
        assert.equal(request.method, 'PUT');
        assert.equal(request.headers['x-amz-user-agent'], undefined);
        assert.deepEqual(request.headers['if-none-match'], ['*']);
        assert.deepEqual(request.headers['x-amz-content-sha256'], [
          'UNSIGNED-PAYLOAD',
        ]);
        assert.equal(request.body, undefined);
        return {
          uri: request.uri,
          headers: {
            'If-None-Match': ['"wrong"'],
            Authorization: ['delegated-test-signature'],
          },
        };
      },
    });
    t.after(io.destroy);
    await io.write(objectPath, Uint8Array.of(1, 2, 3));
    await assert.rejects(
      io.write(objectPath, Uint8Array.of(4)),
      (error) => error.$metadata?.httpStatusCode === 412,
    );
    assert.deepEqual(
      store.files.get('/warehouse/events/data/rows.avro'),
      Buffer.from([1, 2, 3]),
    );
    assert.ok(
      store.requests.every((item) => item.headers['if-none-match'] === '*'),
    );
  },
);
