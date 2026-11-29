import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  RestCatalog,
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import {
  azureEndpointResolver,
  azureLocation,
} from '../../dist/io/azure/file-io.js';
import {
  baseLocation,
  blobHost,
  dfsHost,
  storage,
} from './azure-file-io-fixture.mjs';

const id = { namespace: ['test'], name: 'events' };

const base = '/v1/namespaces/test/tables/events';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

const response = (body) => new Response(stringifyIcebergJson(body));

test('OneLake SAS scope stops at the workspace and directory boundary', async (t) => {
  const host = 'westus-onelake.dfs.fabric.microsoft.com';
  const tablePath = 'Lake.Lakehouse/Tables/dbo/events';
  const location = 'abfss://DemoWorkspace@' + host + '/' + tablePath;
  assert.equal(
    azureEndpointResolver()(azureLocation(location)).hostname,
    'westus-onelake.blob.fabric.microsoft.com',
  );
  const fakeHost = 'onelake.dfs.fabric.microsoft.com.invalid';
  const lookalike = location.replace(host, fakeHost);
  assert.throws(
    () => azureEndpointResolver()(azureLocation(lookalike)),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const store = await storage(t);
  const metadata = createMetadata(location, schema, { formatVersion: 2 });
  metadata['current-snapshot-id'] = 8n;
  metadata['last-sequence-number'] = 1n;
  metadata.snapshots = [{
    'snapshot-id': 8n,
    'sequence-number': 1n,
    'timestamp-ms': 1,
    'manifest-list': location + '/metadata/list.avro',
  }];
  const scoped = {
    prefix: 'https://' + host + '/DemoWorkspace/' + tablePath,
    config: { ['adls.sas-token.' + host]: 'sp=r&sig=workspace-scoped' },
  };
  let filePath;
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    azure: { endpoints: { [host]: store.endpoint } },
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return response({
          endpoints: [
            'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
          ],
        });
      }
      if (url.pathname.endsWith('/credentials')) {
        return response({ 'storage-credentials': [scoped] });
      }
      if (url.pathname.endsWith('/plan')) {
        return response({
          status: 'completed',
          'file-scan-tasks': [{
            'data-file': {
              'file-path': filePath,
              'file-format': 'parquet',
              'file-size-in-bytes': 128,
              'record-count': 1,
              'spec-id': 0,
              content: 'data',
              partition: [],
            },
          }],
        });
      }
      return response({
        metadata,
        'storage-credentials': [scoped],
      });
    },
  });
  for (const outside of [
    location + '-other',
    location.replace('DemoWorkspace@', 'OtherWorkspace@'),
  ]) {
    filePath = outside + '/data/part.parquet';
    await assert.rejects(
      Array.fromAsync(catalog.scan(id, { planning: 'server' })),
      { icebergCode: 'AUTHENTICATION_FAILED' },
    );
  }
  assert.deepEqual(store.requests, []);
});

test(
  'REST Azure renews SAS credentials between blocks and publishes after the block list commits',
  async (t) => {
    const store = await storage(t);
    const location = baseLocation + '/events';
    const metadata = createMetadata(
      location,
      {
        ...schema,
        fields: [{ id: 1, name: 'id', type: 'int', required: true }],
      },
      {
        formatVersion: 2,
        properties: {
          'write.parquet.compression-codec': 'uncompressed',
          'parquet.enable.dictionary': 'false',
        },
      },
    );
    const vendor = (signature) => ({
      prefix: location + '/',
      config: {
        'adls.sas-token.icebergtest': 'sp=rwd&sig=' + signature,
      },
    });
    let metadataLocation = location + '/metadata/v1.json';
    let refreshes = 0;
    store.controls.afterBlock = () => {
      store.rejected.set('first', 'AuthenticationFailed');
    };
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      azure: {
        endpoints: store.endpoints,
        blockUpload: { blockSizeBytes: 256 * 1024 },
      },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        if (url.pathname === base + '/credentials') {
          refreshes++;
          return response({ 'storage-credentials': [vendor('renewed')] });
        }
        assert.equal(url.pathname, base);
        if (request.method === 'POST') {
          assert.equal(store.staged.size, 0);
          const data = [...store.files].filter(([name]) =>
            name.endsWith('.parquet'),
          );
          assert.equal(data.length, 1);
          assert.ok(data[0][1].ids.length > 1);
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
          'storage-credentials': [vendor('first')],
        });
      },
    });
    function* rows() {
      for (let id = 0; id <= 200_000; id++) {
        yield { id };
      }
    }
    assert.equal(
      (await catalog.append(id, rows())).metadataLocation,
      location + '/metadata/v2.json',
    );
    assert.equal(refreshes, 1);
    const blockRequests = store.requests.filter(({ target }) =>
      target.includes('comp=block&'),
    );
    assert.match(blockRequests[1].target, /sig=first$/);
    assert.equal(
      blockRequests[1].target.replace(/sig=first$/, 'sig=renewed'),
      blockRequests[2].target,
    );
    const values = [99_999, 100_000, 199_999, 200_000];
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scan(id, {
          columns: ['id'],
          where: { op: 'in', column: 'id', values },
        }),
      ),
      values.map((id) => ({ id })),
    );
  },
);

test(
  'REST Azure renews an expired SAS with a broader scope and refreshes a rejected plan credential',
  async (t) => {
    const store = await storage(t);
    const metadata = createMetadata(baseLocation + '/events', schema, {
      formatVersion: 2,
    });
    metadata['current-snapshot-id'] = 8n;
    metadata['last-sequence-number'] = 1n;
    metadata.snapshots = [
      {
        'snapshot-id': 8n,
        'sequence-number': 1n,
        'timestamp-ms': 1,
        'manifest-list': baseLocation + '/events/metadata/list.avro',
      },
    ];
    const tasks = ['data', 'other', 'remaining'].map((name, index) => {
      const bytes = Buffer.from(
        encodeParquet(schema, [{ id: BigInt(index + 1) }]),
      );
      store.files.set('events/' + name + '/part.parquet', { bytes });
      return {
        'data-file': {
          'file-path': baseLocation + '/events/' + name + '/part.parquet',
          'file-format': 'parquet',
          'file-size-in-bytes': bytes.length,
          'record-count': 1,
          content: 'data',
          partition: [],
          'spec-id': 0,
        },
      };
    });
    const vendor = (prefix, signature, expiry) => ({
      prefix,
      config: {
        'adls.sas-token.icebergtest': 'sig=' + signature,
        ...(expiry && { 'adls.sas-token-expires-at-ms.icebergtest': expiry }),
      },
    });
    const issued = [
      {
        prefix: 'adls',
        config: { ['adls.sas-token.' + dfsHost]: 'sig=generic' },
      },
      vendor(
        'wasbs://warehouse@' + blobHost + '/events/data/part.parquet',
        'expired',
        '1',
      ),
      vendor(baseLocation + '/events/other/part.parquet', 'rejected'),
      vendor('abfs://west@' + dfsHost + '/events/', 'different-container'),
    ];
    store.rejected.set('rejected', 'AuthenticationFailed');
    let renewals = 0;
    let advertisedEndpoint = store.endpoint;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      token: 'catalog-token',
      azure: { endpoints: store.endpoints },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          });
        }
        if (url.pathname === base) {
          assert.equal(
            request.headers.get('authorization'),
            'Bearer catalog-token',
          );
          assert.equal(
            request.headers.get('x-iceberg-access-delegation'),
            'vended-credentials',
          );
          return response({
            metadata,
            config: {
              token: 'table-token',
              ['adls.sas-token.' + dfsHost]: 'sig=table',
              ['adls.connection-string.' + dfsHost]: advertisedEndpoint,
            },
          });
        }
        assert.equal(
          request.headers.get('authorization'),
          'Bearer table-token',
        );
        if (url.pathname === base + '/plan') {
          return response({
            status: 'completed',
            'plan-id': 'azure-plan',
            'file-scan-tasks': tasks,
            'storage-credentials': issued,
          });
        }
        assert.equal(url.pathname, base + '/credentials');
        assert.equal(url.searchParams.get('planId'), 'azure-plan');
        renewals++;
        return response({
          'storage-credentials': [
            vendor(baseLocation + '/events/data/', 'fresh-data'),
            ...(renewals > 1
              ? [vendor(baseLocation + '/events/other/', 'fresh-other')]
              : []),
          ],
        });
      },
    });
    const rows = await Array.fromAsync(
      catalog.scan(id, { planning: 'server' }),
    );
    assert.deepEqual(rows, [{ id: 1n }, { id: 2n }, { id: 3n }]);
    assert.equal(renewals, 2);
    assert.ok(
      store.requests.every(
        ({ method, headers }) =>
          method === 'GET' && typeof headers.range === 'string',
      ),
    );
    assert.deepEqual(
      store.requests.map(({ target }) =>
        new URL(target, store.endpoint).searchParams.get('sig'),
      ),
      ['fresh-data', 'rejected', 'fresh-other', 'generic'],
    );
    assert.ok(
      store.requests.every(
        (request) => request.headers.authorization === undefined,
      ),
    );

    advertisedEndpoint = 'https://different.invalid';
    const requestsBefore = store.requests.length;
    await assert.rejects(
      Array.fromAsync(catalog.scan(id, { planning: 'server' })),
      /requires a matching client endpoint/,
    );
    assert.equal(store.requests.length, requestsBefore);
  },
);
