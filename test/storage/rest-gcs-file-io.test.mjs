import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  RestCatalog,
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { chunkSize, storage } from './gcs-file-io-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

const id = { namespace: ['test'], name: 'events' };

const base = '/v1/namespaces/test/tables/events';

const plan = 'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan';

const snapshotId = 9_007_199_254_740_993n;

const cloudData = 'gs://iceberg/events/data/rows.avro';

const cloudOther = 'gs://iceberg/events/other/rows.avro';

const cloudSibling = 'gs://iceberg/events/sibling/rows.avro';

const response = (body) => new Response(stringifyIcebergJson(body));

const vendor = (prefix, token, extra = {}) => ({
  prefix,
  config: { 'gcs.oauth2.token': token, ...extra },
});

test(
  'REST GCS renews credentials to open a session before publishing a chunked data file',
  async (t) => {
    const store = await storage(t);
    const location = 'gs://iceberg/events';
    const shape = {
      ...schema,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const metadata = createMetadata(location, shape, {
      formatVersion: 2,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      },
    });
    let metadataLocation = location + '/metadata/v1.json';
    let renewals = 0;
    const kmsKeyName =
      'projects/demo/locations/us/keyRings/ring/cryptoKeys/data';
    store.expired.add('Bearer old-token');
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      gcs: {
        endpoint: store.endpoint,
        resumable: { chunkSizeBytes: chunkSize },
      },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ defaults: { 'gcs.kms-key-name': kmsKeyName } });
        }
        if (url.pathname === base + '/credentials') {
          renewals++;
          return response({
            'storage-credentials': [vendor(location + '/', 'new-token')],
          });
        }
        assert.equal(url.pathname, base);
        if (request.method === 'POST') {
          assert.equal(
            [...store.files.keys()].filter((path) => path.endsWith('.parquet'))
              .length,
            1,
          );
          assert.ok(
            [...store.sessions.values()].every((session) => session.complete),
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
          'storage-credentials': [vendor(location + '/', 'old-token')],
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
    assert.equal(renewals, 1);
    assert.deepEqual(
      store.requests
        .filter(({ url }) => url.searchParams.get('uploadType') === 'resumable')
        .map(({ headers, url }) =>
          [headers.authorization, url.searchParams.get('kmsKeyName')]
        ),
      [['Bearer old-token', kmsKeyName], ['Bearer new-token', kmsKeyName]],
    );
    assert.ok(
      store.requests
        .filter(({ method }) => method === 'PUT')
        .every(({ headers }) => headers.authorization === undefined),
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
  'REST GCS plans use the most specific credentials and refresh rejected or expired scopes',
  async (t) => {
    const store = await storage(t);
    const metadata = createMetadata('gs://iceberg/events', schema, {
      formatVersion: 2,
    });
    metadata['current-snapshot-id'] = snapshotId;
    metadata['last-sequence-number'] = 1n;
    metadata.snapshots = [
      {
        'snapshot-id': snapshotId,
        'sequence-number': 1n,
        'timestamp-ms': 1,
        'manifest-list': 'gs://iceberg/events/metadata/list.avro',
      },
    ];
    const tasks = [cloudData, cloudOther, cloudSibling].map(
      (original, index) => {
        const path = original.replace('.avro', '.parquet');
        const bytes = Buffer.from(
          encodeParquet(schema, [{ id: BigInt(index + 1) }]),
        );
        store.files.set(path.slice(5), { bytes });
        return {
          'data-file': {
            'file-path': path,
            'file-format': 'parquet',
            'file-size-in-bytes': bytes.length,
            'record-count': 1,
            content: 'data',
            partition: [],
            'spec-id': 0,
          },
        };
      },
    );
    store.expired.add('Bearer rejected');
    store.expired.add('Bearer all-gcs');
    let renewals = 0;
    let changedHost = false;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      token: 'catalog-token',
      gcs: { endpoint: store.endpoint },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: [plan] });
        }
        if (url.pathname === base) {
          assert.equal(
            request.headers.get('x-iceberg-access-delegation'),
            'vended-credentials',
          );
          assert.equal(
            request.headers.get('authorization'),
            'Bearer catalog-token',
          );
          return response({
            metadata,
            config: {
              token: 'table-token',
              'gcs.oauth2.token': 'table-storage-token',
              'gcs.service.host': changedHost
                ? 'https://untrusted.invalid'
                : store.endpoint,
            },
          });
        }
        assert.equal(
          request.headers.get('authorization'),
          'Bearer table-token',
        );
        if (url.pathname === base + '/plan') {
          assert.equal(
            request.headers.get('x-iceberg-access-delegation'),
            'vended-credentials',
          );
          return response({
            status: 'completed',
            'plan-id': 'gcs-plan',
            'file-scan-tasks': tasks,
            'storage-credentials': changedHost
              ? []
              : [
                  vendor('gcp', 'all-gcs'),
                  vendor(cloudData.replace('.avro', '.parquet'), 'expired', {
                    'gcs.oauth2.token-expires-at': '1',
                  }),
                  vendor(cloudOther.replace('.avro', '.parquet'), 'rejected', {
                    'gcs.user-project': 'project-other',
                  }),
                  vendor('gs://iceberg-alt/events/', 'different-bucket'),
                ],
          });
        }
        assert.equal(url.pathname, base + '/credentials');
        assert.equal(url.searchParams.get('planId'), 'gcs-plan');
        const fresh = [
          vendor('gs://iceberg/events/data/', 'renewed-data'),
          vendor('gs://iceberg/events/other/', 'renewed-other', {
            'gcs.user-project': 'project-other',
          }),
          vendor('gs://', 'renewed-all'),
        ][renewals++];
        return response({ 'storage-credentials': [fresh] });
      },
    });
    assert.deepEqual(await Array.fromAsync(catalog.scan(id)), [
      { id: 1n },
      { id: 2n },
      { id: 3n },
    ]);
    assert.equal(renewals, 3);
    assert.deepEqual(
      store.requests.map((item) => [
        item.headers.authorization,
        item.url.searchParams.get('userProject'),
      ]),
      [
        ['Bearer renewed-data', null],
        ['Bearer rejected', 'project-other'],
        ['Bearer renewed-other', 'project-other'],
        ['Bearer all-gcs', null],
        ['Bearer renewed-all', null],
      ],
    );
    assert.ok(
      store.requests.every(
        ({ url, headers }) =>
          url.searchParams.get('alt') === 'media' &&
          typeof headers.range === 'string',
      ),
    );
    changedHost = true;
    await assert.rejects(
      Array.fromAsync(catalog.scan(id)),
      /advertised by the catalog requires a matching client endpoint/,
    );
    assert.equal(store.requests.length, 5);
  },
);
