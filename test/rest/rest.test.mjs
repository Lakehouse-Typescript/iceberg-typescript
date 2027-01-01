import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { gzipSync } from 'node:zlib';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { setImmediate as nextTick } from 'node:timers/promises';
import { parquetMetadata } from '../parquet/parquet-fixtures.mjs';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  RestCatalogError,
  RestCommitUnknownError,
  createMetadata,
  getIcebergErrorCode,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import {
  encodeManifest,
  EntryStatus,
  FileContent,
  ManifestContent,
} from '../../dist/entrypoints/manifests.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { applyTableCommit } from '../../dist/entrypoints/rest.js';
import { RestTransport } from '../../dist/catalog/rest/transport/transport.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const location = 'file:///warehouse/ns/table';
const identifier = { namespace: ['sales', 'City One'], name: 'a+b' };
const id = 9_223_372_036_854_775_807n;

test('REST sends bearer tokens only over HTTPS or loopback HTTP', async () => {
  const fetch = async () => assert.fail('sent a bearer token over remote HTTP');
  const remote = 'http://catalog.invalid';
  const insecure = {
    icebergCode: 'INVALID_ARGUMENT',
    message: /bearer tokens require HTTPS or loopback HTTP/,
  };
  for (const auth of [
    { token: 'fixture' },
    { token: async () => 'fixture' },
    { properties: { token: 'fixture' } },
    { headers: { Authorization: 'bEaReR fixture' } },
  ]) {
    await assert.rejects(
      RestCatalog.connect(remote, { ...auth, fetch }), insecure,
    );
  }

  const transport = new RestTransport(new URL(remote), { fetch }, undefined);
  await assert.rejects(
    transport.request('GET', 'v1/config', {}, undefined, {
      authConfig: { token: 'fixture' },
    }),
    insecure,
  );
  const signer = new URL('http://signer.invalid');
  await assert.rejects(
    transport.request('POST', signer, {}, {}, {
      signerAuth: { origin: signer, token: 'fixture' },
    }),
    insecure,
  );

  for (const endpoint of [
    'https://catalog.invalid',
    'http://localhost',
    'http://127.0.0.1',
    'http://[::1]',
  ]) {
    await RestCatalog.connect(endpoint, {
      token: 'fixture',
      async fetch(_url, { headers }) {
        assert.equal(headers.get('authorization'), 'Bearer fixture');
        return Response.json({});
      },
    });
  }
  await RestCatalog.connect(remote, {
    async fetch(_url, { headers }) {
      assert.equal(headers.get('authorization'), null);
      return Response.json({});
    },
  });
});

test('REST sends the Iceberg product after caller products and before comments', async () => {
  const versions = [];
  const fetch = async (_url, { headers }) => {
    const agent = headers.get('user-agent');
    const version = headers.get('x-client-version');
    versions.push([agent, version]);
    return new Response('{}');
  };
  await RestCatalog.connect('https://catalog.invalid', { fetch });
  await RestCatalog.connect('https://catalog.invalid', {
    fetch,
    headers: {
      'user-agent': 'analytics/2 adapter/1 iceberg-typescript/old (node 24)',
    },
  });
  const version = versions[0][1];
  assert.ok(version);
  assert.deepEqual(versions, [
    [`iceberg-typescript/${version}`, version],
    [`analytics/2 adapter/1 iceberg-typescript/${version} (node 24)`, version],
  ]);
});

test('REST requires opt-in for built-in local file access', async () => {
  const root = 's3://warehouse/events';
  const clean = createMetadata(root, schema, { formatVersion: 2 });
  const remote = {
    ...clean,
    'current-snapshot-id': 1n,
    'last-sequence-number': 1n,
    snapshots: [{
      'snapshot-id': 1n,
      'sequence-number': 1n,
      'timestamp-ms': 1,
      'manifest-list': 'file:///unused/list.avro',
    }],
  };
  let table = createMetadata(location, schema, { formatVersion: 2 });
  const fetch = async (url) => new Response(
    url.pathname === '/v1/config' ? '{}' : stringifyIcebergJson({
      metadata: table,
      'metadata-location': table.location + '/metadata/v1.json',
    }),
  );
  const host = 'https://catalog.invalid';
  const defaultCatalog = await RestCatalog.connect(host, { fetch });
  await assert.rejects(defaultCatalog.openTable(identifier), {
    icebergCode: 'ACCESS_DENIED',
  });
  const local = await RestCatalog.connect(host, {
    fetch, allowLocalFileIO: true,
  });
  assert.equal(
    (await local.openTable(identifier)).metadata.location, location,
  );
  const catalog = await RestCatalog.connect(host, {
    fetch, allowLocalFileIO: false, s3: {},
  });
  await assert.rejects(catalog.openTable(identifier), {
    icebergCode: 'ACCESS_DENIED',
  });
  table = remote;
  const opened = await catalog.openTable(identifier);
  await assert.rejects(opened.planFiles(), { icebergCode: 'ACCESS_DENIED' });
  await assert.rejects(
    catalog.removeOrphanFiles(identifier, { location }),
    { icebergCode: 'ACCESS_DENIED' },
  );
});

const metadata = {
  ...createMetadata(location, schema),
  'current-snapshot-id': id,
  snapshots: [
    {
      'snapshot-id': id,
      'timestamp-ms': 1,
      'manifest-list': 'file:///metadata/snap.avro',
    },
  ],
};
const envelope = {
  metadata,
  'metadata-location': location + '/metadata/v1.metadata.json',
};

const scanEndpoints = [
  'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
  'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}',
  'DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}',
  'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks',
];
const tablePath = '/v1/namespaces/sales%1FCity%20One/tables/a%2Bb';
const response = (body) => new Response(stringifyIcebergJson(body));

test('REST sends typed storage delegation on table requests', async () => {
  const delegation = 'x-iceberg-access-delegation';
  for (const [options, expected] of [
    [{ accessDelegation: 'none', s3: {} }, 'none'],
    [{ accessDelegation: false, s3: {} }, null],
    [{ accessDelegation: 'remote-signing' }, 'remote-signing'],
    [
      { accessDelegation: ['remote-signing', 'vended-credentials'] },
      'remote-signing,vended-credentials',
    ],
  ]) {
    const observed = [];
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      ...options,
      async fetch(url, request) {
        observed.push(request.headers.get(delegation));
        return response(url.pathname === '/v1/config' ? {} : envelope);
      },
    });
    await catalog.loadTableMetadata(identifier);
    assert.deepEqual(observed, [null, expected]);
  }
  const headers = { [delegation]: 'vended-credentials' };
  for (const options of [
    { accessDelegation: [], s3: {} },
    { accessDelegation: ['none', 'remote-signing'] },
    { accessDelegation: 'remote-signing', headers },
  ]) {
    await assert.rejects(
      RestCatalog.connect('https://catalog.invalid', options),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  }
});

test('REST distinguishes pre-dispatch errors and lost responses', async () => {
  const tokenError = new Error('Token unavailable');
  const fetchError = new Error('Connection closed');
  let tokenUnavailable = false;
  let posts = 0;
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    token() {
      if (tokenUnavailable) {
        throw tokenError;
      }
      return 'test-token';
    },
    async fetch(url, request) {
      if (request.method === 'POST') {
        posts++;
        throw fetchError;
      }
      assert.equal(url.pathname, '/v1/config');
      return response({});
    },
  });
  const change = { identifier, requirements: [], updates: [] };

  tokenUnavailable = true;
  await assert.rejects(catalog.commitTable(change), (error) => {
    assert.equal(error, tokenError);
    return true;
  });
  assert.equal(posts, 0);

  tokenUnavailable = false;
  await assert.rejects(
    catalog.commitTable(change),
    (error) =>
      error instanceof RestCommitUnknownError &&
      getIcebergErrorCode(error) === 'COMMIT_STATE_UNKNOWN' &&
      error.cause === fetchError,
  );
  assert.equal(posts, 1);
});

test('REST classifies the same HTTP conflict by operation', async () => {
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return response({});
      }
      return new Response(null, { status: 409, statusText: 'Conflict' });
    },
  });
  const isCode = (code) => (error) =>
    error instanceof RestCatalogError &&
    error.status === 409 &&
    error.type === 'Conflict' &&
    getIcebergErrorCode(error) === code;
  await assert.rejects(
    catalog.commitTable({ identifier, requirements: [], updates: [] }),
    isCode('COMMIT_CONFLICT'),
  );
  await assert.rejects(
    catalog.createTable(identifier, schema),
    isCode('CATALOG_ALREADY_EXISTS'),
  );
  await assert.rejects(
    catalog.createView(identifier, {
      schema,
      representations: [{ type: 'sql', sql: 'SELECT 1', dialect: 'test' }],
    }),
    isCode('CATALOG_ALREADY_EXISTS'),
  );
  await assert.rejects(
    catalog.dropNamespace(identifier.namespace),
    isCode('NAMESPACE_NOT_EMPTY'),
  );
});

test(
  'REST preserves staged files when a reported conflict may have committed them',
  async () => {
    for (const outcome of ['applied', 'rejected', 'unavailable']) {
      const files = new Map();
      const state = createMetadata('memory://tables/events', schema, {
        formatVersion: 2,
        properties: {
          'commit.status-check.num-retries': '0',
        },
      });
      let submitted;
      const catalog = await RestCatalog.connect('http://catalog.invalid', {
        properties: { 'rest.client.max-retries': '0' },
        fileIO: () => ({
          async write(path, bytes) {
            files.set(path, bytes);
          },
          async read(path) {
            assert.ok(files.has(path), path);
            return files.get(path);
          },
          async delete(path) {
            files.delete(path);
          },
        }),
        async fetch(url, request) {
          if (url.pathname === '/v1/config') {
            return response({});
          }
          if (request.method === 'GET') {
            if (submitted && outcome === 'unavailable') {
              return new Response(null, { status: 503 });
            }
            return response({
              metadata: state,
              'metadata-location': 'memory://tables/events/v1.json',
            });
          }
          assert.equal(submitted, undefined);
          submitted = parseIcebergJson(request.body).updates.find(
            (update) => update.action === 'add-snapshot',
          ).snapshot;
          if (outcome === 'applied') {
            state.snapshots.push(submitted);
            state['current-snapshot-id'] = submitted['snapshot-id'];
            state['last-sequence-number'] = submitted['sequence-number'];
            (state.refs ??= {}).main = {
              type: 'branch',
              'snapshot-id': submitted['snapshot-id'],
            };
          }
          return new Response(
            JSON.stringify({
              error: { type: 'CommitFailedException', message: 'conflict' },
            }),
            { status: 409 },
          );
        },
      });
      const append = catalog.append(identifier, [{ id: 1n }], {
        format: 'avro',
        retries: 0,
      });
      if (outcome === 'applied') {
        assert.equal(
          (await append).metadata['current-snapshot-id'],
          BigInt(submitted['snapshot-id']),
        );
        assert.deepEqual(await Array.fromAsync(catalog.scan(identifier)), [
          { id: 1n },
        ]);
      } else {
        await assert.rejects(
          append,
          outcome === 'rejected' ? RestCatalogError : RestCommitUnknownError,
        );
      }
      assert.equal(
        files.has(submitted['manifest-list']),
        outcome !== 'rejected',
      );
      assert.equal(files.size, outcome === 'rejected' ? 0 : 3);
    }
  },
);

const referencedBy = [
  { namespace: ['a+b'], name: 'c*d' },
  { namespace: ['prod', 'data lake'], name: 'view,name' },
];
const referenceQuery =
  'referenced-by=a%2Bb%1Fc%2Ad,prod%1Fdata%20lake%1Fview%2Cname';

test(
  'REST scan polls and reads deferred tasks with their own deletes and the server residual',
  async () => {
    const scanSchema = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'label', type: 'string', required: false },
      ],
    };
    const loaded = {
      ...envelope,
      metadata: { ...metadata, schemas: [scanSchema], 'last-column-id': 2 },
      config: { token: 'table-token' },
    };
    const data = new Map();
    const row = 9_007_199_254_740_993n;
    const positionSchema = {
      ...schema,
      fields: [
        { id: 2147483546, name: 'file_path', type: 'string', required: true },
        { id: 2147483545, name: 'pos', type: 'long', required: true },
      ],
    };
    const file = (name, content, schema, rows) => {
      const path = 'memory://scan/' + name + '.avro';
      const bytes = encodeRows(schema, rows);
      data.set(path, bytes);
      return {
        'file-path': path,
        'file-format': 'avro',
        'record-count': rows.length,
        'file-size-in-bytes': bytes.length,
        'spec-id': 0,
        partition: [],
        content,
      };
    };
    const first = file('first', 'data', scanSchema, [
      { id: row, label: null },
      { id: row + 1n, label: 'skip' },
      { id: row + 2n, label: 'early' },
    ]);
    const second = {
      ...file('second', 'data', scanSchema, [
        { id: row + 3n, label: 'late' },
        { id: row + 4n, label: 'late' },
      ]),
      'content-stats': {
        1: { 'avg-value-size-in-bytes': 8 },
        2: { 'avg-value-size-in-bytes': 4 },
      },
    };
    const firstDelete = file(
      'delete-first',
      'position-deletes',
      positionSchema,
      [{ file_path: first['file-path'], pos: 2n }],
    );
    const secondDelete = file(
      'delete-second',
      'position-deletes',
      positionSchema,
      [{ file_path: second['file-path'], pos: 0n }],
    );
    const credentials = [
      { prefix: 'memory://scan/', config: { bearer: 'storage-token' } },
    ];
    const renewed = [
      { prefix: credentials[0].prefix, config: { bearer: 'renewed-token' } },
    ];
    const calls = [];
    let polls = 0;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      token: 'catalog-token',
      fileIO: async (table, context) => {
        assert.deepEqual(table.storageCredentials, credentials);
        assert.deepEqual(await context.loadCredentials(), renewed);
        return {
          async read(path) {
            assert.ok(data.has(path), path);
            return data.get(path);
          },
        };
      },
      async fetch(url, request) {
        const path = url.pathname;
        calls.push([request.method, path]);
        if (path === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        assert.equal(
          request.headers.get('authorization'),
          path === tablePath ? 'Bearer catalog-token' : 'Bearer table-token',
        );
        if (path === tablePath) {
          assert.equal(url.search, '?snapshots=all&' + referenceQuery);
          return response(loaded);
        }
        if (path === tablePath + '/credentials') {
          assert.equal(request.method, 'GET');
          assert.equal(url.searchParams.get('planId'), 'plan / +');
          assert.ok(url.search.endsWith('&' + referenceQuery));
          return response({ 'storage-credentials': renewed });
        }
        if (path === tablePath + '/plan') {
          assert.equal(request.method, 'POST');
          assert.deepEqual(parseIcebergJson(request.body), {
            'snapshot-id': id,
            'case-sensitive': true,
            'use-snapshot-schema': true,
            select: ['id'],
            filter: { type: 'gt-eq', term: 'id', value: row },
            'stats-fields': ['id', 'label'],
          });
          return response({ status: 'submitted', 'plan-id': 'plan / +' });
        }
        if (path === tablePath + '/plan/plan%20%2F%20%2B') {
          if (++polls === 1) {
            return response({ status: 'submitted' });
          }
          return response({
            status: 'completed',
            'storage-credentials': credentials,
            'plan-tasks': ['opaque/remainder'],
            'delete-files': [firstDelete],
            'file-scan-tasks': [
              {
                'data-file': first,
                'delete-file-references': [0],
                'residual-filter': {
                  type: 'not-in',
                  child: { type: 'reference', id: 2 },
                  values: {
                    type: 'literals',
                    'data-type': 'string',
                    values: ['skip'],
                  },
                },
              },
            ],
          });
        }
        assert.equal(path, tablePath + '/tasks');
        assert.deepEqual(parseIcebergJson(request.body), {
          'plan-task': 'opaque/remainder',
        });
        return response({
          'delete-files': [secondDelete],
          'file-scan-tasks': [
            { 'data-file': second, 'delete-file-references': [0] },
          ],
        });
      },
    });
    const options = {
      referencedBy,
      snapshotId: id,
      columns: ['id'],
      statsFields: ['id', 'label'],
      where: { op: 'gte', column: 'id', value: row },
    };
    const plan = await catalog.planTableScan(identifier, options);
    assert.equal(plan.planId, 'plan / +');
    assert.deepEqual(
      plan.tasks[1].averageValueSizes,
      new Map([
        [1, 8],
        [2, 4],
      ]),
    );
    calls.length = 0;
    polls = 0;
    assert.deepEqual(await Array.fromAsync(catalog.scan(identifier, options)), [
      { id: row },
      { id: row + 4n },
    ]);
    assert.deepEqual(
      calls.map(([method]) => method),
      ['GET', 'POST', 'GET', 'GET', 'POST', 'GET'],
    );
  },
);

test(
  'REST scans validate filters on an empty table without submitting a plan',
  async () => {
    const empty = createMetadata(location, schema);
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO() {
        assert.fail('opened file I/O for an empty table');
      },
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        assert.equal(url.pathname, tablePath);
        return response({ metadata: empty });
      },
    });
    const invalid = { where: { op: 'eq', column: 'missing', value: 1n } };
    const valid = { where: { op: 'eq', column: 'id', value: 1n } };
    for (const plan of [
      (options) => catalog.planTableScan(identifier, options),
      (options) => catalog.planTableAppendScan(identifier, options),
    ]) {
      await assert.rejects(plan(invalid), /Unknown filter column missing/);
      assert.deepEqual(await plan(valid), {
        snapshotId: null,
        tasks: [],
        storageCredentials: [],
      });
    }
    await assert.rejects(
      Array.fromAsync(catalog.scan(identifier, invalid)),
      /Unknown filter column missing/,
    );
    await assert.rejects(
      catalog.countRows(identifier, invalid),
      /Unknown filter column missing/,
    );
    assert.equal(await catalog.countRows(identifier, valid), 0n);
  },
);

test(
  'REST case-insensitive scans bind selection, filters, and named server residuals',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-case-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const table = await (
      await LocalTable.create(dir, schema)
    ).append([{ id: 1n }, { id: 2n }], { format: 'avro' });
    const [{ file }] = await table.planFiles();
    const requests = [];
    let residual;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        if (url.pathname === tablePath) {
          return response({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          });
        }
        assert.equal(url.pathname, tablePath + '/plan');
        requests.push(parseIcebergJson(request.body));
        return response({
          status: 'completed',
          'file-scan-tasks': [
            {
              'data-file': {
                content: 'data',
                'spec-id': 0,
                'file-path': file.path,
                'file-format': 'avro',
                'file-size-in-bytes': file.fileSize,
                'record-count': file.recordCount,
                partition: [],
              },
              'residual-filter': residual,
            },
          ],
        });
      },
    });
    const options = {
      columns: ['ID'],
      caseSensitive: false,
      where: { op: 'gte', column: 'Id', value: 1n },
    };
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scan(identifier, { ...options, planning: 'client' }),
      ),
      [{ id: 1n }, { id: 2n }],
    );
    residual = { type: 'eq', term: 'ID', value: 2 };
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scan(identifier, { ...options, planning: 'server' }),
      ),
      [{ id: 2n }],
    );
    assert.equal(requests.at(-1)['case-sensitive'], false);
    assert.deepEqual(requests.at(-1).select, ['id']);
    assert.deepEqual(requests.at(-1).filter, {
      type: 'gt-eq',
      term: 'id',
      value: 1,
    });
    residual = {
      type: 'eq',
      left: { type: 'reference', name: 'ID' },
      right: 2,
    };
    const where = {
      op: 'gte',
      left: { type: 'reference', name: 'iD' },
      right: { type: 'literal', value: 1 },
    };
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scan(identifier, {
          ...options,
          where,
          predicateEncoding: 'current',
        }),
      ),
      [{ id: 2n }],
    );
    assert.deepEqual(requests.at(-1).filter, {
      type: 'gt-eq',
      left: { type: 'reference', name: 'id' },
      right: 1,
    });
    await assert.rejects(
      catalog.planTableScan(identifier, { columns: ['ID'] }),
      /Unknown scan column ID/,
    );
  },
);

test(
  'REST snapshot scans request just refs for current and named heads and full history for time travel',
  async () => {
    const old = 10n;
    const tagged = 20n;
    const snapshots = [
      {
        'snapshot-id': old,
        'timestamp-ms': 1,
        'manifest-list': 'file:///metadata/old.avro',
      },
      {
        'snapshot-id': tagged,
        'timestamp-ms': 2,
        'manifest-list': 'file:///metadata/tagged.avro',
        'parent-snapshot-id': old,
      },
      {
        ...metadata.snapshots[0],
        'timestamp-ms': 3,
        'parent-snapshot-id': tagged,
      },
    ];
    const state = {
      ...metadata,
      snapshots,
      refs: { published: { type: 'tag', 'snapshot-id': tagged } },
      'snapshot-log': snapshots.map(
        ({ 'snapshot-id': snapshotId, 'timestamp-ms': time }) => ({
          'snapshot-id': snapshotId,
          'timestamp-ms': time,
        }),
      ),
    };
    const modes = [];
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        if (url.pathname === tablePath) {
          const mode = url.searchParams.get('snapshots');
          modes.push(mode);
          return response({
            ...envelope,
            metadata:
              mode === 'refs'
                ? { ...state, snapshots: snapshots.slice(1) }
                : state,
          });
        }
        assert.equal(url.pathname, tablePath + '/plan');
        return response({
          status: 'completed',
          'plan-id': String(parseIcebergJson(request.body)['snapshot-id']),
        });
      },
    });
    assert.equal((await catalog.planTableScan(identifier)).planId, String(id));
    assert.equal(
      (await catalog.planTableScan(identifier, { ref: 'published' })).planId,
      String(tagged),
    );
    assert.equal(
      (await catalog.planTableScan(identifier, { snapshotId: old })).planId,
      String(old),
    );
    assert.equal(
      (await catalog.planTableScan(identifier, { asOf: 1 })).planId,
      String(old),
    );
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(identifier, { ref: 'published' })),
      [],
    );
    assert.equal(
      (await catalog.loadTableMetadata(identifier)).metadata.snapshots.length,
      3,
    );
    assert.deepEqual(modes, ['refs', 'refs', 'all', 'all', 'refs', 'all']);
  },
);

test(
  'REST sends a planning row hint and still applies the output limit',
  async () => {
    const rows = [{ id: 1n }, { id: 2n }, { id: 3n }];
    const path = 'memory://hint/data.avro';
    const bytes = encodeRows(schema, rows);
    const requestBodies = [];
    let rules;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => ({
        async read(location) {
          assert.equal(location, path);
          return bytes;
        },
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        if (url.pathname === tablePath) {
          return response({ ...envelope, 'read-restrictions': rules });
        }
        assert.equal(url.pathname, tablePath + '/plan');
        requestBodies.push(parseIcebergJson(request.body));
        return response({
          status: 'completed',
          'file-scan-tasks': [
            {
              'data-file': {
                'file-path': path,
                'file-format': 'avro',
                'file-size-in-bytes': bytes.length,
                'record-count': rows.length,
                'spec-id': 0,
                content: 'data',
                partition: [],
              },
            },
          ],
        });
      },
    });
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(identifier, { limit: 1 })),
      [{ id: 1n }],
    );
    assert.equal(requestBodies.at(-1)['min-rows-requested'], 1);
    const max = (1n << 63n) - 1n;
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(identifier, { limit: max })),
      rows,
    );
    assert.equal(requestBodies.at(-1)['min-rows-requested'], max);
    const planned = requestBodies.length;
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(identifier, { limit: 0n })), [],
    );
    assert.equal(requestBodies.length, planned);
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scan(identifier, { limit: 1, filter: (row) => row.id > 1n }),
      ),
      [{ id: 2n }],
    );
    assert.equal(requestBodies.at(-1)['min-rows-requested'], undefined);
    rules = {
      'required-row-filter': {
        type: 'gt',
        left: { type: 'reference', id: 1 },
        right: { type: 'literal', value: 2 },
      },
    };
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(identifier, { limit: 1 })),
      [{ id: 3n }],
    );
    assert.equal(requestBodies.at(-1)['min-rows-requested'], undefined);
  },
);

test(
  'REST scan fetches deferred tasks concurrently and preserves their order',
  { timeout: 5000 },
  async () => {
    const handles = Array.from({ length: 12 }, (_, i) => `page-${i}`);
    const requests = [];
    const eighth = Promise.withResolvers();
    let active = 0;
    let peak = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        if (url.pathname === tablePath) {
          return response(envelope);
        }
        if (url.pathname === tablePath + '/plan') {
          return response({ status: 'completed', 'plan-tasks': handles });
        }
        assert.equal(url.pathname, tablePath + '/tasks');
        const handle = parseIcebergJson(request.body)['plan-task'];
        requests.push(handle);
        peak = Math.max(peak, ++active);
        if (requests.length === 8) {
          eighth.resolve();
        }
        await eighth.promise;
        if (handle === handles[0]) {
          await nextTick();
        }
        active--;
        return response({
          ...(handle === handles[1] && { 'plan-tasks': ['nested'] }),
          'file-scan-tasks': [
            {
              'data-file': {
                'file-path': `${location}/${handle}.avro`,
                'file-format': 'avro',
                'file-size-in-bytes': 128,
                'record-count': 1,
                'spec-id': 0,
                partition: [],
                content: 'data',
              },
            },
          ],
        });
      },
    });
    const plan = await catalog.planTableScan(identifier);
    assert.equal(peak, 8);
    assert.deepEqual(requests, [...handles, 'nested']);
    assert.deepEqual(
      plan.tasks.map((task) => task.file.path),
      [...handles, 'nested'].map((handle) => `${location}/${handle}.avro`),
    );
  },
);

test(
  'REST scan cancels sibling requests when a deferred task fails',
  { timeout: 5000 },
  async () => {
    const entered = Promise.withResolvers();
    const cancelled = Promise.withResolvers();
    const failure = new Error('deferred task failed');
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        if (url.pathname === tablePath) {
          return response(envelope);
        }
        if (url.pathname === tablePath + '/plan') {
          return response({
            status: 'completed',
            'plan-id': 'plan',
            'plan-tasks': ['first', 'second'],
          });
        }
        if (
          url.pathname === tablePath + '/plan/plan' &&
          request.method === 'DELETE'
        ) {
          return new Response(null, { status: 204 });
        }
        assert.equal(url.pathname, tablePath + '/tasks');
        if (parseIcebergJson(request.body)['plan-task'] === 'first') {
          await entered.promise;
          throw failure;
        }
        return new Promise((resolve, reject) => {
          request.signal.addEventListener(
            'abort',
            () => {
              cancelled.resolve();
              reject(request.signal.reason);
            },
            { once: true },
          );
          entered.resolve();
        });
      },
    });
    await assert.rejects(
      catalog.planTableScan(identifier),
      (error) => error === failure,
    );
    await cancelled.promise;
  },
);

test('REST rejects duplicate or stale deletion vectors', async () => {
  const v3 = {
    ...envelope,
    metadata: {
      ...metadata,
      'format-version': 3,
      'next-row-id': 2n,
      snapshots: [{
        ...metadata.snapshots[0],
        'first-row-id': 0n,
        'added-rows': 2n,
      }],
    },
  };
  const dataFile = {
    'file-path': location + '/data.parquet',
    'file-format': 'parquet',
    'file-size-in-bytes': 128,
    'record-count': 2,
    'spec-id': 0,
    partition: [],
    content: 'data',
    'data-sequence-number': 2,
  };
  let sequence = 2;
  const vector = (name) => ({
    ...dataFile,
    'file-path': location + '/' + name + '.puffin',
    'file-format': 'puffin',
    content: 'position-deletes',
    'record-count': 1,
    'referenced-data-file': dataFile['file-path'],
    'content-offset': 4,
    'content-size-in-bytes': 32,
    'data-sequence-number': sequence,
  });
  let references = [0];
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return response({ endpoints: scanEndpoints });
      }
      if (url.pathname === tablePath) {
        return response(v3);
      }
      assert.equal(url.pathname, tablePath + '/plan');
      return response({
        status: 'completed',
        'delete-files': [vector('a'), vector('b')],
        'file-scan-tasks': [{
          'data-file': dataFile,
          'delete-file-references': references,
        }],
      });
    },
  });
  const { tasks: [single] } = await catalog.planTableScan(identifier);
  assert.equal(single.deletes.length, 1);
  references = [0, 1];
  await assert.rejects(catalog.planTableScan(identifier), {
    icebergCode: 'INVALID_RESPONSE',
    message: /Multiple deletion vectors/,
  });
  references = [0];
  sequence = 1;
  await assert.rejects(catalog.planTableScan(identifier), {
    icebergCode: 'INVALID_RESPONSE', message: /Deletion vector predates/,
  });
});

test(
  'REST ignores position delete sort order and validates its partition',
  async () => {
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 1,
          'field-id': 1000,
          name: 'id_p',
          transform: 'identity',
        },
      ],
    };
    const partitioned = {
      ...createMetadata(location, schema, { formatVersion: 2, partitionSpec }),
      'current-snapshot-id': id,
      snapshots: metadata.snapshots,
    };
    const file = {
      'file-path': location + '/data/records.parquet',
      'file-format': 'parquet',
      'record-count': 1,
      'file-size-in-bytes': 128,
      'spec-id': 0,
      partition: [1],
      content: 'data',
      'sort-order-id': 0,
    };
    const deletion = {
      ...file,
      'file-path': location + '/data/positions.parquet',
      content: 'position-deletes',
      'referenced-data-file': file['file-path'],
      'sort-order-id': 8,
      partition: [1],
    };
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        if (url.pathname === tablePath) {
          return response({ metadata: partitioned });
        }
        assert.equal(url.pathname, tablePath + '/plan');
        return response({
          status: 'completed',
          'delete-files': [deletion],
          'file-scan-tasks': [
            { 'data-file': file, 'delete-file-references': [0] },
          ],
        });
      },
    });
    const { tasks: [task] } = await catalog.planTableScan(identifier);
    assert.equal(task.file.sortOrderId, 0);
    assert.equal(task.deletes[0].file.sortOrderId, null);

    deletion.partition = [2];
    await assert.rejects(
      catalog.planTableScan(identifier),
      /Mismatched partition tuples/,
    );
  },
);

test(
  'REST task groups preserve client-planned Parquet ranges for worker scans',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-task-groups-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const rows = Array.from({ length: 64 }, (_, index) => ({
      id: BigInt(index),
      payload: String(index).padStart(4, '0') + 'x'.repeat(900),
    }));
    let table = await LocalTable.create(dir, {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'payload', type: 'string', required: true },
      ],
    }, {
      formatVersion: 2,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.row-group-size-bytes': '12000',
        'read.split.target-size': '8192',
        'read.split.open-file-cost': '0',
      },
    });
    table = await table.append(rows, { maxRowsPerFile: rows.length });
    const fetch = async (url) => {
      if (url.pathname === '/v1/config') {
        return response({ endpoints: [] });
      }
      assert.equal(url.pathname, tablePath);
      return response({
        metadata: table.metadata,
        'metadata-location': table.metadataLocation,
      });
    };
    const planner = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      fetch,
    });
    const worker = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      fetch,
    });
    const plan = await planner.planTableTaskGroups(identifier, {
      snapshotId: table.metadata['current-snapshot-id'],
    });
    assert.equal(plan.snapshotId, table.metadata['current-snapshot-id']);
    assert.ok(plan.taskGroups.flat().some(({ range }) => range !== undefined));

    const scanned = [];
    for (const tasks of plan.taskGroups) {
      const group = {
        snapshotId: plan.snapshotId,
        tasks,
        storageCredentials: plan.storageCredentials,
        ...(plan.planId !== undefined && { planId: plan.planId }),
        ...(plan.metadataLocation !== undefined && {
          metadataLocation: plan.metadataLocation,
        }),
        ...(plan.tableUuid !== undefined && { tableUuid: plan.tableUuid }),
      };
      scanned.push(...await Array.fromAsync(
        worker.scanPlannedTaskGroup(identifier, group, { columns: ['id'] }),
      ));
    }
    assert.deepEqual(
      scanned.map(({ id }) => id).sort((left, right) => Number(left - right)),
      rows.map(({ id }) => id),
    );
  },
);

test(
  'REST residuals prune Parquet groups with their own null semantics and preserve masked scans and lineage',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-parquet-residual-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'score', type: 'long', required: false },
        { id: 3, name: 'payload', type: 'string', required: true },
      ],
    };
    const input = Array.from({ length: 64 }, (_, i) => ({
      id: BigInt(i),
      score: i < 32 ? null : BigInt(i - 32),
      payload: String(i).padStart(4, '0') + 'a'.repeat(1020),
    }));
    let table = await LocalTable.create(dir, definition, {
      formatVersion: 3,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.row-group-size-bytes': '12000',
      },
    });
    table = await table.append(input);
    const [{ file, dataSequenceNumber }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 50n }]);
    const [
      {
        deletes: [{ file: vector }],
      },
    ] = await table.planFiles();
    const layout = parquetMetadata(await localFileIO.read(file.path));
    assert.ok(layout.row_groups.length >= 5);
    const wireFile = (data, content) => ({
      'file-path': data.path,
      'file-format': data.format.toLowerCase(),
      'record-count': data.recordCount,
      'file-size-in-bytes': data.fileSize,
      'spec-id': 0,
      partition: [],
      content,
    });
    const dataFile = {
      ...wireFile(file, 'data'),
      'first-row-id': file.firstRowId,
      'data-sequence-number': dataSequenceNumber,
    };
    const deleteFile = {
      ...wireFile(vector, 'position-deletes'),
      'referenced-data-file': vector.referencedDataFile,
      'content-offset': vector.contentOffset,
      'content-size-in-bytes': vector.contentSize,
    };
    const ranges = [];
    let residual;
    let rules;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fileIO() {
        return {
          read(path) {
            assert.notEqual(path, file.path);
            return localFileIO.read(path);
          },
          readRange(path, offset, length) {
            if (
              path === file.path &&
              offset + BigInt(length) !== file.fileSize
            ) {
              ranges.push([offset, offset + BigInt(length)]);
            }
            return localFileIO.readRange(path, offset, length);
          },
        };
      },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        if (url.pathname === tablePath) {
          return response({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
            'read-restrictions': rules,
          });
        }
        assert.equal(url.pathname, tablePath + '/plan');
        assert.equal(parseIcebergJson(request.body).filter, undefined);
        return response({
          status: 'completed',
          'delete-files': [deleteFile],
          'file-scan-tasks': [
            {
              'data-file': dataFile,
              'delete-file-references': [0],
              'residual-filter': residual,
            },
          ],
        });
      },
    });
    const ref = (id) => ({ type: 'reference', id });
    const expr = (type, id, right) => ({ type, left: ref(id), right });
    const largest = {
      type: 'or',
      left: expr('lt', 1, 49n),
      right: expr('gt', 1, 51n),
    };
    const modern = { type: 'not', child: largest };
    const legacy = {
      type: 'and',
      left: { type: 'gt-eq', term: 'id', value: 49n },
      right: { type: 'lt-eq', term: 'id', value: 51n },
    };
    const run = async (next, options = {}) => {
      residual = next;
      ranges.length = 0;
      const rows = await Array.fromAsync(
        catalog.scan(identifier, {
          planning: 'server',
          lineage: true,
          columns: ['id', 'score', 'payload'],
          ...options,
        }),
      );
      const groups = layout.row_groups.filter((group) => {
        const column = group.columns[2].meta_data;
        const start = column.dictionary_page_offset ?? column.data_page_offset;
        return ranges.some(
          ([min, max]) =>
            min <= start && max >= start + column.total_compressed_size,
        );
      });
      return { ids: rows.map((row) => [row.id, row._row_id]), groups, rows };
    };
    for (const expression of [modern, legacy]) {
      const result = await run(expression);
      assert.deepEqual(result.ids, [
        [49n, 49n],
        [51n, 51n],
      ]);
      assert.equal(result.groups.length, 1);
    }
    const modernNull = await run(expr('lt', 2, 0n));
    assert.deepEqual(modernNull.ids, []);
    assert.equal(modernNull.groups.length, 0);
    const legacyNull = await run({ type: 'lt', term: 'score', value: 0n });
    assert.deepEqual(
      legacyNull.ids,
      input.slice(0, 32).map(({ id }) => [id, id]),
    );
    assert.equal(
      legacyNull.groups.length,
      layout.row_groups.filter(
        (group) => group.columns[1].meta_data.statistics.null_count > 0n,
      ).length,
    );
    const metadata = await run(undefined, {
      columns: ['id', '_file', '_pos', '_deleted'],
      limit: 1,
      where: { op: 'eq', column: '_pos', value: 50n },
    });
    assert.deepEqual(metadata.rows, [
      {
        id: 50n,
        _file: file.path,
        _pos: 50n,
        _deleted: true,
        _row_id: 50n,
        _last_updated_sequence_number: dataSequenceNumber,
      },
    ]);
    rules = {
      'required-column-projections': [
        { 'field-id': 2, action: 'mask-to-fixed-value' },
      ],
    };
    const masked = await run(modern, {
      where: { op: 'eq', column: 'score', value: 0n },
    });
    assert.deepEqual(masked.ids, [
      [49n, 49n],
      [51n, 51n],
    ]);
    assert.ok(masked.rows.every((row) => row.score === 0n));
    assert.equal(masked.groups.length, 1);
  },
);

test(
  'REST credential loads use the catalog route, scoped authorization and strict response types',
  async () => {
    const credentials = [
      { prefix: 'memory://warehouse/', config: { bearer: 'storage-token' } },
    ];
    const path =
      '/catalog/v1/sandbox/namespaces/sales%23City%20One/tables/a%2Bb';
    const chain =
      '?referenced-by=a%2Bb%23c%2Ad,prod%23data%20lake%23view%2Cname';
    let credentialReads = 0;
    const catalog = await RestCatalog.connect(
      'https://catalog.invalid/catalog',
      {
        token: 'catalog-token',
        headers: { 'X-Iceberg-Access-Delegation': 'vended-credentials' },
        async fileIO(table, context) {
          assert.deepEqual(table.storageCredentials, credentials);
          assert.deepEqual(await context.loadCredentials(), credentials);
          return {
            read() {
              throw new Error('Unexpected storage read');
            },
          };
        },
        async fetch(url, request) {
          assert.equal(request.method, 'GET');
          if (url.pathname === '/catalog/v1/config') {
            return response({
              overrides: { prefix: 'sandbox', 'namespace-separator': '%23' },
            });
          }
          if (url.pathname === path) {
            assert.equal(
              request.headers.get('x-iceberg-access-delegation'),
              'vended-credentials',
            );
            assert.equal(
              request.headers.get('authorization'),
              'Bearer catalog-token',
            );
            assert.equal(url.search, '?snapshots=all&' + chain.slice(1));
            return response({
              ...envelope,
              config: { token: 'table-token' },
              'storage-credentials': credentials,
            });
          }
          assert.equal(url.pathname, path + '/credentials');
          credentialReads++;
          if (credentialReads === 1) {
            assert.equal(
              request.headers.get('authorization'),
              'Bearer table-token',
            );
            assert.equal(url.search, chain);
            return response({ 'storage-credentials': credentials });
          }
          assert.equal(
            request.headers.get('authorization'),
            'Bearer caller-token',
          );
          assert.equal(url.searchParams.get('planId'), 'opaque+#/χ');
          if (credentialReads === 2) {
            return response({ 'storage-credentials': credentials });
          }
          if (credentialReads === 3) {
            return response({
              'storage-credentials': [
                { prefix: 'memory:', config: { expires: 42 } },
              ],
            });
          }
          return new Response(
            '{"error":{"type":"NoSuchTableException",' +
              '"message":"Missing table"}}',
            { status: 404 },
          );
        },
      },
    );
    await catalog.openTable(identifier, { referencedBy });
    const options = { planId: 'opaque+#/χ', token: 'caller-token' };
    assert.deepEqual(
      await catalog.loadTableCredentials(identifier, options),
      credentials,
    );
    await assert.rejects(
      catalog.loadTableCredentials(identifier, options),
      /Expected string for storage credential property/,
    );
    await assert.rejects(
      catalog.loadTableCredentials(identifier, options),
      (error) =>
        error instanceof RestCatalogError &&
        error.status === 404 &&
        error.type === 'NoSuchTableException',
    );
    const stop = new Error('stop credential refresh');
    await assert.rejects(
      catalog.loadTableCredentials(identifier, {
        ...options,
        signal: AbortSignal.abort(stop),
      }),
      stop,
    );
    assert.equal(credentialReads, 4);
  },
);

test(
  'REST storage signing applies table configuration and returns the signed URI and multivalued headers',
  async () => {
    const config = {
      properties: { scope: 'table', purpose: 'scan' },
      headers: { 'X-Sign-Scope': ['read', 'data'] },
    };
    const input = {
      uri: 'https://objects.invalid/data%2Fpart.parquet?part=1',
      region: 'test-region',
      method: 'GET',
      headers: { Range: ['bytes=64-127'], 'X-Object-Tag': ['first', 'second'] },
      properties: { scope: 'caller', custom: 'value' },
      provider: 's3',
    };
    const signed = {
      uri: input.uri + '&signature=test',
      headers: {
        Authorization: ['signed'],
        'X-Object-Tag': ['first', 'second'],
      },
    };
    const expected = { ...signed, cacheControl: 'private, max-age=30' };
    let signs = 0;
    const catalog = await RestCatalog.connect(
      'https://catalog.invalid/catalog',
      {
        token: 'catalog-token',
        headers: { 'X-Iceberg-Access-Delegation': 'remote-signing' },
        async fileIO(table, context) {
          assert.deepEqual(table.remoteSigningConfig, config);
          assert.deepEqual(await context.signStorageRequest(input), expected);
          return {
            read() {
              throw new Error('Unexpected storage read');
            },
          };
        },
        async fetch(url, request) {
          if (url.pathname === '/catalog/v1/config') {
            return response({});
          }
          if (url.pathname === '/catalog' + tablePath) {
            assert.equal(url.search, '?snapshots=all&' + referenceQuery);
            assert.equal(
              request.headers.get('authorization'),
              'Bearer catalog-token',
            );
            assert.equal(
              request.headers.get('x-iceberg-access-delegation'),
              'remote-signing',
            );
            return response({
              ...envelope,
              config: { token: 'table-token' },
              'remote-signing-config': config,
            });
          }
          assert.equal(url.pathname, '/catalog' + tablePath + '/sign');
          assert.equal(url.search, '');
          assert.equal(request.method, 'POST');
          assert.equal(
            request.headers.get('authorization'),
            'Bearer table-token',
          );
          assert.equal(request.headers.get('x-sign-scope'), 'read, data');
          assert.equal(request.headers.has('range'), false);
          assert.deepEqual(parseIcebergJson(request.body), {
            ...input,
            properties: { scope: 'table', custom: 'value', purpose: 'scan' },
          });
          signs++;
          return Response.json(signed, {
            headers: { 'Cache-Control': expected.cacheControl },
          });
        },
      },
    );
    await catalog.openTable(identifier, { referencedBy });
    assert.deepEqual(
      await catalog.signStorageRequest(identifier, input, { referencedBy }),
      expected,
    );
    assert.equal(input.properties.scope, 'caller');
    assert.equal(signs, 2);
  },
);

test(
  'REST storage signing uses separate authorization for an explicitly configured external signer',
  async () => {
    const input = {
      uri: 'https://objects.invalid/bucket?delete',
      region: 'region',
      method: 'POST',
      headers: {},
      body: '<Delete/>',
    };
    let signs = 0;
    let scoped = false;
    const options = {
      token: 'catalog-token',
      headers: { 'x-catalog-tenant': 'private-catalog' },
      async fetch(url, request) {
        if (url.href === 'https://catalog.invalid/v1/config') {
          return response({});
        }
        if (url.origin === 'https://catalog.invalid') {
          assert.equal(url.pathname, tablePath);
          return response({
            ...envelope,
            config: {
              ...(scoped
                ? { 'urn:ietf:params:oauth:token-type:jwt': 'table-subject' }
                : { token: 'table-token' }),
              'signer.uri': 'https://signer.invalid/routing',
              'signer.endpoint': '/legacy/sign?mode=legacy',
            },
            'remote-signing-config': {
              headers: { 'x-sign-server': ['default'] },
            },
          });
        }
        assert.equal(
          url.href,
          'https://signer.invalid/routing/legacy/sign?mode=legacy',
        );
        assert.equal(
          request.headers.get('authorization'),
          'Bearer signer-token',
        );
        assert.equal(request.headers.has('x-catalog-tenant'), false);
        assert.equal(request.headers.get('x-sign-server'), 'default');
        assert.equal(request.headers.get('x-signer-tenant'), 'external-signer');
        assert.deepEqual(parseIcebergJson(request.body), input);
        assert.equal(request.redirect, 'error');
        signs++;
        return Response.json({
          uri: input.uri,
          headers: signs === 1 ? {} : { 'x-invalid': 'scalar' },
        });
      },
    };
    const unconfigured = await RestCatalog.connect(
      'https://catalog.invalid',
      options,
    );
    await assert.rejects(
      unconfigured.signStorageRequest(identifier, input),
      /origin requires explicit configuration/,
    );
    assert.equal(signs, 0);
    const configured = await RestCatalog.connect('https://catalog.invalid', {
      ...options,
      remoteSigner: {
        origin: 'https://signer.invalid',
        token: () => 'signer-token',
        headers: { 'x-signer-tenant': 'external-signer' },
      },
    });
    assert.deepEqual(await configured.signStorageRequest(identifier, input), {
      uri: input.uri,
      headers: {},
    });
    await assert.rejects(
      configured.signStorageRequest(identifier, input),
      /Expected array for signing header values/,
    );
    scoped = true;
    signs = 0;
    assert.deepEqual(await configured.signStorageRequest(identifier, input), {
      uri: input.uri,
      headers: {},
    });
  },
);

test(
  'REST scan cancels submitted plans and enforces the required planning mode',
  async () => {
    const controller = new AbortController();
    const stop = new Error('stop');
    let cancellations = 0;
    let mode = 'server';
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      async fetch(url, request) {
        const path = url.pathname;
        if (path === '/v1/config') {
          return response({ endpoints: scanEndpoints });
        }
        if (path === tablePath) {
          return response({
            ...envelope,
            config: { 'scan-planning-mode': mode, token: 'table-token' },
          });
        }
        if (path === tablePath + '/plan') {
          return response({ status: 'submitted', 'plan-id': 'pending' });
        }
        assert.equal(path, tablePath + '/plan/pending');
        if (request.method === 'GET') {
          controller.abort(stop);
          return response({ status: 'submitted' });
        }
        assert.equal(request.method, 'DELETE');
        assert.equal(request.signal.aborted, false);
        assert.equal(
          request.headers.get('authorization'),
          'Bearer table-token',
        );
        cancellations++;
        return new Response(null, { status: 204 });
      },
    });
    await assert.rejects(
      catalog.openTable(identifier),
      /requires server-side planning/,
    );
    await assert.rejects(
      Array.fromAsync(catalog.scan(identifier, { planning: 'client' })),
      /requires server-side planning/,
    );
    await assert.rejects(
      catalog.planTableScan(identifier, { signal: controller.signal }),
      (error) => error === stop || error.cause === stop,
    );
    assert.equal(cancellations, 1);
    mode = 'client';
    await assert.rejects(
      catalog.planTableScan(identifier),
      /requires client-side planning/,
    );
    await assert.rejects(
      Array.fromAsync(catalog.scan(identifier, { planning: 'server' })),
      /requires client-side planning/,
    );
  },
);

test(
  'REST namespace existence uses advertised HEAD and supports legacy GET',
  async () => {
    for (const head of [true, false]) {
      const catalog = await RestCatalog.connect('http://catalog.invalid', {
        async fetch(url, request) {
          if (url.pathname === '/v1/config') {
            return response({
              endpoints: head
                ? ['HEAD /v1/{prefix}/namespaces/{namespace}']
                : [],
              overrides: { prefix: 'api tenant', 'namespace-separator': '%23' },
            });
          }
          const prefix = '/v1/api%20tenant/namespaces/';
          assert.equal(request.method, head ? 'HEAD' : 'GET');
          if (url.pathname === prefix + 'sales%23City%20One') {
            return head
              ? new Response(null, { status: 204 })
              : response({ namespace: identifier.namespace, properties: {} });
          }
          if (url.pathname === prefix + 'missing') {
            return new Response(null, { status: 404 });
          }
          assert.equal(url.pathname, prefix + 'forbidden');
          return new Response(null, { status: 403 });
        },
      });
      assert.equal(await catalog.namespaceExists(identifier.namespace), true);
      assert.equal(await catalog.namespaceExists(['missing']), false);
      await assert.rejects(
        catalog.namespaceExists(['forbidden']),
        (error) => error instanceof RestCatalogError && error.status === 403,
      );
    }
  },
);

test('REST table existence uses advertised HEAD or falls back to GET', async (
  ) => {
  for (const endpoints of [
    undefined,
    ['GET /v1/{prefix}/namespaces/{namespace}/tables/{table}'],
    ['HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}'],
  ]) {
    const head = endpoints?.some((endpoint) => endpoint.startsWith('HEAD'));
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ endpoints });
        }
        assert.equal(request.method, head ? 'HEAD' : 'GET');
        if (url.pathname === tablePath) {
          return head
            ? new Response(null, { status: 204 })
            : response(envelope);
        }
        if (url.pathname.endsWith('/missing')) {
          return new Response(null, { status: 404 });
        }
        return new Response(null, { status: 403 });
      },
    });
    assert.equal(await catalog.tableExists(identifier), true);
    assert.equal(
      await catalog.tableExists({ ...identifier, name: 'missing' }),
      false,
    );
    await assert.rejects(
      catalog.tableExists({ ...identifier, name: 'forbidden' }),
      { status: 403 },
    );
  }
});

test(
  'REST table creation merges catalog defaults, caller properties, and overrides in order',
  async () => {
    const requests = [];
    const stop = new Error('leave the staged table uncommitted');
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      properties: {
        'table-default.from-client': 'client',
        'table-default.from-server': 'client-default',
      },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({
            defaults: {
              'table-default.from-server': 'server-default',
              'table-default.precedence': 'default',
              'table-default.write.format.default': 'avro',
            },
            overrides: {
              'table-override.precedence': 'override',
              'table-override.format-version': '3',
              'unrelated.property': 'ignored',
            },
          });
        }
        assert.equal(url.pathname, '/v1/namespaces/sales%1FCity%20One/tables');
        assert.equal(request.method, 'POST');
        const body = parseIcebergJson(request.body);
        requests.push(body);
        const metadata = createMetadata(location, body.schema, {
          formatVersion: 3,
        });
        return response({
          metadata,
          ...(!body['stage-create'] && {
            'metadata-location': envelope['metadata-location'],
          }),
        });
      },
    });
    const options = {
      schema,
      properties: {
        'write.format.default': 'parquet',
        precedence: 'caller',
        'format-version': '2',
      },
      transformResolver: () => undefined,
    };
    const { 'format-version': _version, ...properties } = options.properties;
    const table = await catalog.createTable(identifier, schema, {
      properties, formatVersion: 2,
      transformResolver: options.transformResolver,
    });
    assert.equal(table.metadataLocation, envelope['metadata-location']);
    assert.equal(table.metadata['format-version'], 3);
    assert.deepEqual(table.schema, schema);
    await assert.rejects(
      catalog.createTable(identifier, schema, { formatVersion: 5 }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      catalog.createTransaction(identifier, options, () => {
        throw stop;
      }),
      (error) => error === stop,
    );
    assert.deepEqual(
      requests.map((body) => [body['stage-create'], body.properties]),
      [false, true].map((staged) => [
        staged,
        {
          'from-client': 'client',
          'from-server': 'client-default',
          'write.format.default': 'parquet',
          precedence: 'override',
          'format-version': '3',
        },
      ]),
    );
    assert.equal(options.properties['format-version'], '2');
  },
);

test(
  'REST replacement protects retained v4 paths and does not turn authorization failures into creates',
  async () => {
    const withHistory = {
      ...createMetadata(location, schema, { formatVersion: 4 }),
      'metadata-log': [
        { 'timestamp-ms': 1, 'metadata-file': 'metadata/v0.metadata.json' },
      ],
    };
    const observed = [];
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      allowLocalFileIO: true,
      metadataLocationGuard: (metadataLocation) => ({
        type: 'assert-revision',
        metadataLocation,
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        observed.push([url.pathname, request.method]);
        if (url.pathname.endsWith('/forbidden')) {
          return new Response(null, { status: 403 });
        }
        assert.equal(url.pathname, tablePath);
        if (request.method === 'GET') {
          return response({
            metadata: withHistory,
            'metadata-location': envelope['metadata-location'],
            config: { token: 'resource-token' },
          });
        }
        assert.equal(request.method, 'POST');
        assert.equal(
          request.headers.get('authorization'),
          'Bearer resource-token',
        );
        const body = parseIcebergJson(request.body);
        assert.deepEqual(body.requirements.at(-1), {
          type: 'assert-revision',
          metadataLocation: envelope['metadata-location'],
        });
        assert.equal(
          body.updates.some((update) => update.action === 'set-location'),
          false,
        );
        return response({
          metadata: { ...withHistory, properties: { marker: 'replacement' } },
          'metadata-location': location + '/metadata/v2.metadata.json',
        });
      },
    });
    await assert.rejects(
      catalog.replaceTransaction(
        identifier,
        { schema, location: 'file:///different/table' },
        () => assert.fail('callback after invalid v4 location'),
      ),
      /cannot rebase retained v4 paths/,
    );
    await assert.rejects(
      catalog.createOrReplaceTransaction(
        { ...identifier, name: 'forbidden' },
        { schema },
        () => assert.fail('callback after denied load'),
      ),
      { status: 403 },
    );
    const result = await catalog.replaceTransaction(
      identifier,
      { schema, properties: { marker: 'replacement' } },
      (tx) => {
        assert.equal(tx.table.metadata.location, location);
        assert.equal(
          tx.table.metadata['metadata-log'][0]['metadata-file'],
          location + '/metadata/v0.metadata.json',
        );
      },
    );
    assert.equal(result.metadata.properties.marker, 'replacement');
    assert.deepEqual(
      observed.map(([, method]) => method),
      ['GET', 'GET', 'GET', 'POST'],
    );
  },
);

test(
  'REST table registration forwards overwrite and requests delegated access',
  async () => {
    const config = { token: 'registered-token' };
    const payloads = [];
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      s3: {},
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(
          url.pathname,
          '/v1/namespaces/sales%1FCity%20One/register',
        );
        assert.equal(request.method, 'POST');
        assert.equal(
          request.headers.get('x-iceberg-access-delegation'),
          'vended-credentials,remote-signing',
        );
        payloads.push(parseIcebergJson(request.body));
        return response({ ...envelope, config });
      },
    });
    assert.deepEqual(
      (
        await catalog.registerTableResponse(
          identifier,
          envelope['metadata-location'],
          { overwrite: true },
        )
      ).config,
      config,
    );
    await catalog.registerTableResponse(
      identifier,
      envelope['metadata-location'],
    );
    const expected = {
      name: identifier.name,
      'metadata-location': envelope['metadata-location'],
    };
    assert.deepEqual(payloads, [{ ...expected, overwrite: true }, expected]);
  },
);

test('REST cancels catalog responses above the decoded size limit', async () => {
  const chunk = new Uint8Array(1024 * 1024);
  let canceled = false;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return response({});
      }
      return new Response(new ReadableStream({
        pull(controller) {
          controller.enqueue(chunk);
        },
        cancel() {
          canceled = true;
        },
      }));
    },
  });
  await assert.rejects(
    catalog.loadTable(identifier), /response exceeds 64 MiB/,
  );
  assert.equal(canceled, true);
});

test(
  'REST unregister returns the final metadata from the dedicated POST',
  async () => {
    const metadataLocation = location + '/metadata/v9.metadata.json';
    const calls = [];
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      headers: { 'Idempotency-Key': 'configured-static-key' },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({
            'idempotency-key-lifetime': 'PT30M',
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/' +
                'unregister',
            ],
          });
        }
        assert.equal(url.pathname, tablePath + '/unregister');
        assert.equal(url.search, '');
        assert.equal(request.method, 'POST');
        assert.equal(request.body, undefined);
        calls.push(request.headers.get('idempotency-key'));
        if (calls.length === 1) {
          return response({ metadata, 'metadata-location': metadataLocation });
        }
        return new Response(
          '{"error":{"type":"NoSuchTableException","message":"Alre' +
            'ady unregistered"}}',
          { status: 404 },
        );
      },
    });
    const firstStarted = Date.now();
    const result = await catalog.unregisterTable(identifier);
    const firstFinished = Date.now();
    assert.equal(result.metadataLocation, metadataLocation);
    assert.equal(result.metadata['current-snapshot-id'], id);
    assert.equal(result.metadata.snapshots[0]['snapshot-id'], id);
    const secondStarted = Date.now();
    await assert.rejects(
      catalog.unregisterTable(identifier),
      (error) =>
        error instanceof RestCatalogError &&
        error.status === 404 &&
        error.type === 'NoSuchTableException',
    );
    const secondFinished = Date.now();
    assert.equal(new Set(calls).size, 2);
    for (const [key, started, finished] of [
      [calls[0], firstStarted, firstFinished],
      [calls[1], secondStarted, secondFinished],
    ]) {
      assert.match(
        key,
        /^[a-f\d]{8}-[a-f\d]{4}-7[a-f\d]{3}-[89ab][a-f\d]{3}-[a-f\d]{12}$/,
      );
      const timestamp = Number.parseInt(key.slice(0, 13).replace('-', ''), 16);
      assert.ok(timestamp >= started && timestamp <= finished);
    }
  },
);

test(
  'REST prefers identity encoding on loopback and honors caller preferences',
  async (t) => {
    const received = [];
    const payload = '{"snapshot-id":9223372036854775807}';
    const server = createServer((request, response) => {
      const encoding = request.headers['accept-encoding'];
      received.push(encoding);
      if (request.headers['if-none-match'] === '"snapshot"') {
        response.writeHead(304).end();
        return;
      }
      response.setHeader('Content-Type', 'application/json');
      response.setHeader('ETag', '"snapshot"');
      if (encoding?.includes('gzip')) {
        response.setHeader('Content-Encoding', 'gzip');
        response.end(gzipSync(payload));
      } else {
        response.end(payload);
      }
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    });
    const base = new URL('http://127.0.0.1:' + server.address().port);
    const expected = {
      body: { 'snapshot-id': 9223372036854775807n },
      etag: '"snapshot"',
    };
    const direct = new RestTransport(base, {}, undefined);
    assert.deepEqual(await direct.request('GET', '/table'), expected);
    assert.deepEqual(
      await direct.request('GET', '/table', {}, undefined, {
        ifNoneMatch: '"snapshot"',
      }),
      { body: undefined, notModified: true },
    );
    assert.deepEqual(
      await new RestTransport(
        base,
        {
          headers: { 'Accept-Encoding': 'gzip' },
        },
        undefined,
      ).request('GET', '/table'),
      expected,
    );
    assert.deepEqual(
      await new RestTransport(
        base,
        {
          fetch(input, options) {
            assert.equal(options.headers.get('accept-encoding'), null);
            return fetch(input, options);
          },
        },
        undefined,
      ).request('GET', '/table'),
      expected,
    );

    assert.deepEqual(received.slice(0, 3), ['identity', 'identity', 'gzip']);
    assert.match(received[3], /gzip/);
  },
);

test(
  'REST retries transient GET and HEAD responses without a mutation key',
  async () => {
    for (const method of ['GET', 'HEAD']) {
      let attempts = 0;
      const transport = new RestTransport(new URL('http://catalog.invalid'), {
        async fetch(_, request) {
          assert.equal(request.method, method);
          assert.equal(request.headers.has('idempotency-key'), false);
          attempts++;
          return attempts === 1
            ? new Response(null, {
                status: 429,
                headers: { 'Retry-After': '0' },
              })
            : new Response(null, { status: 204 });
        },
      });
      await transport.request(method, 'v1/config');
      assert.equal(attempts, 2);
    }
  },
);

test('REST treats commit HTTP 408 as an unknown outcome', async () => {
  const transport = new RestTransport(new URL('http://catalog.invalid'), {
    properties: { 'rest.client.max-retries': '0' },
    fetch: async () => new Response(null, { status: 408 }),
  });
  await assert.rejects(
    transport.request('POST', '/table', {}, {}, { commit: true }),
    (error) =>
      error instanceof RestCommitUnknownError &&
      error.cause instanceof RestCatalogError &&
      error.cause.status === 408,
  );
  await assert.rejects(transport.request('GET', '/table'), {
    name: 'RestCatalogError',
    status: 408,
  });
});

test('REST preserves the HTTP status when a non-OK commit body is aborted', async () => {
  const reading = Promise.withResolvers();
  const controller = new AbortController();
  const transport = new RestTransport(
    new URL('http://catalog.invalid'),
    {
      fetch: async () => new Response(
        new ReadableStream({
          pull() {
            reading.resolve();
          },
        }),
        { status: 503 },
      ),
    },
  );
  const pending = transport.request(
    'POST', '/table', {}, undefined,
    { commit: true, signal: controller.signal },
  );
  await reading.promise;
  controller.abort(new Error('stop reading error body'));
  await assert.rejects(
    pending,
    (error) =>
      error instanceof RestCommitUnknownError &&
      error.cause instanceof RestCatalogError &&
      error.cause.status === 503,
  );
});

test(
  'REST retries keyed mutations with the same key and body on transient errors',
  { timeout: 12000 },
  async () => {
    const attempts = [];
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      properties: { 'rest.client.max-retries': '2' },
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({ 'idempotency-key-lifetime': 'PT1M' });
        }
        assert.equal(url.pathname, '/v1/namespaces');
        assert.equal(request.method, 'POST');
        attempts.push({
          key: request.headers.get('idempotency-key'),
          body: request.body,
        });
        if (attempts.length === 1) {
          return new Response(null, {
            status: 503,
            headers: { 'retry-after': '1' },
          });
        }
        if (attempts.length === 2) {
          throw new TypeError('fetch failed', {
            cause: Object.assign(new Error('socket reset'), {
              code: 'ECONNRESET',
            }),
          });
        }
        return response({
          namespace: ['sales'],
          properties: { owner: 'analytics' },
        });
      },
    });
    await catalog.createNamespace(['sales'], { owner: 'analytics' });
    assert.equal(attempts.length, 3);
    assert.ok(attempts[0].key);
    assert.deepEqual(attempts[0], attempts[1]);
    assert.deepEqual(attempts[0], attempts[2]);
  },
);

test(
  'REST reports an unknown outcome when a commit retry falls outside its key lifetime or timeout',
  async () => {
    for (const [lifetime, timeoutMs, retries] of [
      ['PT1S', 10000, '5'],
      ['PT1H', 500, '5'],
      ['PT1H', 10000, '0'],
      [undefined, 10000, '5'],
    ]) {
      let attempts = 0;
      const catalog = await RestCatalog.connect('https://catalog.invalid', {
        timeoutMs,
        properties: { 'rest.client.max-retries': retries },
        async fetch(url) {
          if (url.pathname === '/v1/config') {
            return response({ 'idempotency-key-lifetime': lifetime });
          }
          attempts++;
          return new Response(
            '{"error":{"type":"ServiceUnavailableException","message' +
              '":"Unavailable"}}',
            { status: 503, headers: { 'retry-after': '1' } },
          );
        },
      });
      await assert.rejects(
        catalog.createNamespace(['sales']),
        (error) =>
          error instanceof RestCommitUnknownError &&
          error.cause instanceof RestCatalogError &&
          error.cause.status === 503 &&
          error.cause.message === 'Unavailable',
      );
      assert.equal(attempts, 1);
    }
  },
);

test('REST DELETE cancels its pending retry when the caller aborts', async (
  ) => {
  const first = Promise.withResolvers();
  const controller = new AbortController();
  const reason = new Error('stop retrying');
  let attempts = 0;
  const transport = new RestTransport(
    new URL('https://catalog.invalid'),
    {
      async fetch(url, request) {
        assert.equal(url.pathname, '/v1/namespaces/sales');
        assert.equal(request.method, 'DELETE');
        assert.ok(request.headers.get('idempotency-key'));
        attempts++;
        first.resolve();
        return new Response(null, {
          status: 429,
          headers: { 'retry-after': '1' },
        });
      },
    },
    60_000,
  );
  const pending = transport.request(
    'DELETE',
    '/v1/namespaces/sales',
    {},
    undefined,
    { signal: controller.signal },
  );
  await first.promise;
  await nextTick();
  controller.abort(reason);
  await assert.rejects(pending, (error) => error === reason);
  assert.equal(attempts, 1);
});

test(
  'REST namespace pagination uses the negotiated size and follows empty pages',
  async () => {
    const pages = new Map([
      ['', { namespaces: [['first']], 'next-page-token': ' + / next' }],
      [' + / next', { 'next-page-token': 'next%2Fpage' }],
      ['next%2Fpage', { namespaces: [['second']], 'next-page-token': null }],
    ]);
    const requested = [];
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      properties: { 'rest-page-size': '4' },
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return response({
            overrides: { 'rest-page-size': '2', 'namespace-separator': '%23' },
          });
        }
        assert.equal(url.pathname, '/v1/namespaces');
        assert.equal(url.searchParams.get('parent'), 'sales#City One');
        const token = url.searchParams.get('pageToken');
        assert.ok(pages.has(token));
        requested.push([token, url.searchParams.get('pageSize')]);
        return response(pages.get(token));
      },
    });
    assert.deepEqual(
      await catalog.listNamespaces(identifier.namespace),
      [['first'], ['second']],
    );
    assert.deepEqual(
      requested,
      [...pages.keys()].map((token) => [token, '2']),
    );
    requested.length = 0;
    assert.deepEqual(
      await catalog.listNamespaces(identifier.namespace, { pageSize: 1 }),
      [['first'], ['second']],
    );
    assert.deepEqual(
      requested,
      [...pages.keys()].map((token) => [token, '1']),
    );
  },
);

test(
  'REST table, view, and function listings accept a final page with no identifiers',
  async () => {
    const paths = [];
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        paths.push(url.pathname);
        return response({});
      },
    });
    assert.deepEqual(
      await catalog.listTables(identifier.namespace),
      [],
    );
    assert.deepEqual(
      await catalog.listViews(identifier.namespace),
      [],
    );
    assert.deepEqual(
      await catalog.listFunctions(identifier.namespace),
      [],
    );
    assert.deepEqual(
      paths.map((path) => path.split('/').at(-1)),
      ['tables', 'views', 'functions'],
    );
  },
);

test(
  'REST pagination validates sizes and detects continuation loops before yielding a repeated page',
  async () => {
    let requests = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(url.searchParams.has('pageSize'), false);
        assert.equal(url.searchParams.get('pageToken'), requests ? 'same' : '');
        requests++;
        return response({ namespaces: [['first']], 'next-page-token': 'same' });
      },
    });
    for (const size of [0, -1, 1.5, Infinity]) {
      await assert.rejects(
        catalog.listNamespaces([], { pageSize: size }),
        /Invalid page size/,
      );
    }
    assert.equal(requests, 0);
    const listing = catalog.iterateNamespaces();
    assert.deepEqual(await listing.next(), { value: ['first'], done: false });
    await assert.rejects(listing.next(), /repeated a page token/);
    assert.equal(requests, 2);
  },
);

test(
  'REST retries full snapshot loads without the optional query and preserves refs-only reads',
  async () => {
    const calls = [];
    const tag = '"implicit-all"';
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(url.pathname, tablePath);
        const snapshots = url.searchParams.get('snapshots');
        const etag = request.headers.get('if-none-match');
        calls.push({
          snapshots,
          etag,
          reference: url.search.endsWith(referenceQuery),
        });
        if (snapshots !== null) {
          return Response.json(
            { error: { message: 'Unknown query parameter' } },
            { status: 400 },
          );
        }
        if (etag === tag) {
          return new Response(null, { status: 304 });
        }
        return new Response(stringifyIcebergJson(envelope), {
          headers: { ETag: tag },
        });
      },
    });

    const loaded = await catalog.loadTableMetadata(identifier, {
      referencedBy,
    });
    assert.equal(loaded.etag, tag);
    assert.equal(loaded.metadata['current-snapshot-id'], id);
    assert.equal(
      await catalog.loadTableMetadataIfChanged(identifier, tag, {
        referencedBy,
        snapshots: 'all',
      }),
      undefined,
    );
    await assert.rejects(
      catalog.loadTableMetadata(identifier, {
        referencedBy,
        snapshots: 'refs',
      }),
      (error) => error instanceof RestCatalogError && error.status === 400,
    );
    assert.deepEqual(calls, [
      { snapshots: 'all', etag: null, reference: true },
      { snapshots: null, etag: null, reference: true },
      { snapshots: null, etag: tag, reference: true },
      { snapshots: 'refs', etag: null, reference: true },
    ]);
  },
);

test(
  'REST conditional table loads scope the ETag to a snapshot query and handle 304',
  async () => {
    const first = 'W/"prior"';
    const next = '"updated"';
    const labels = {
      'object-labels': { product: 'sales' },
      fields: [{ 'field-id': 1, labels: { dataType: 'identifier' } }],
    };
    const calls = [];
    let status = 304;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      token: 'catalog-token',
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(url.pathname, tablePath);
        assert.equal(request.method, 'GET');
        assert.equal(
          request.headers.get('authorization'),
          'Bearer catalog-token',
        );
        calls.push({
          search: url.search,
          etag: request.headers.get('if-none-match'),
        });
        if (status === 304) {
          return new Response(null, { status });
        }
        if (status === 404) {
          return new Response(
            '{"error":{"type":"NoSuchTableException",' +
              '"message":"Missing table"}}',
            { status },
          );
        }
        return new Response(
          stringifyIcebergJson({
            ...envelope,
            config: { token: 'fresh-table-token' },
            labels,
          }),
          {
            headers: { ETag: next },
          },
        );
      },
    });
    const expectedUuid = envelope.metadata['table-uuid'].toUpperCase();
    const options = { snapshots: 'refs', referencedBy, expectedUuid };
    await assert.rejects(
      catalog.loadTableMetadataIfChanged(identifier, '  ', options),
      /Missing table ETag/,
    );
    assert.equal(calls.length, 0);
    assert.equal(
      await catalog.loadTableMetadataIfChanged(identifier, first, options),
      undefined,
    );
    assert.deepEqual(calls.at(-1), {
      search: '?snapshots=refs&' + referenceQuery,
      etag: first,
    });
    await assert.rejects(
      catalog.loadTableMetadata(identifier),
      (error) => error instanceof RestCatalogError && error.status === 304,
    );
    assert.deepEqual(calls.at(-1), { search: '?snapshots=all', etag: null });
    status = 200;
    const fresh = await catalog.loadTableMetadataIfChanged(
      identifier, first, options,
    );
    assert.equal(fresh.etag, next);
    assert.equal(fresh.metadata['current-snapshot-id'], id);
    assert.equal(fresh.config.token, 'fresh-table-token');
    assert.deepEqual(fresh.labels, labels);
    assert.equal(
      (await catalog.loadTableMetadata(identifier, { expectedUuid })).metadata[
        'table-uuid'
      ],
      envelope.metadata['table-uuid'],
    );
    const replaced = {
      ...options,
      expectedUuid: 'e20d98b3-edf5-438b-8ed9-b9f4dd93b7af',
    };
    await assert.rejects(
      catalog.loadTableMetadata(identifier, replaced),
      /Table UUID changed/,
    );
    await assert.rejects(
      catalog.loadTableMetadataIfChanged(identifier, first, replaced),
      /Table UUID changed/,
    );
    status = 404;
    await assert.rejects(
      catalog.loadTableMetadataIfChanged(identifier, next),
      (error) =>
        error instanceof RestCatalogError &&
        error.status === 404 &&
        error.type === 'NoSuchTableException',
    );
  },
);

test(
  'REST keeps negotiated escapes on the wire and rejects encoded relative prefixes',
  async () => {
    const catalog = await RestCatalog.connect(
      'https://catalog.example/iceberg/main|warehouse',
      {
        async fetch(url) {
          if (url.pathname.endsWith('/v1/config')) {
            assert.equal(url.pathname, '/iceberg/main%7Cwarehouse/v1/config');
            return response({ overrides: { prefix: 'main%7Cwarehouse' } });
          }
          assert.equal(
            url.pathname,
            '/iceberg/main%7Cwarehouse/v1/main%7Cwarehouse/namespaces',
          );
          return response({ namespaces: [['events']] });
        },
      },
    );
    assert.deepEqual(await catalog.listNamespaces(), [
      ['events'],
    ]);
    await assert.rejects(
      RestCatalog.connect('https://catalog.example/', {
        fetch: async () => response({ overrides: { prefix: 'tenant/%2E%2e' } }),
      }),
      /Empty or relative REST path segment/,
    );
  },
);

test(
  'REST negotiates config, pages namespace paths, preserves bigint commits and handles uncertainty',
  async (t) => {
    const requests = [];
    const make = (res, status, body) => {
      res.writeHead(status, {
        'content-type': 'application/json',
        etag: '"version"',
      });
      res.end(body === undefined ? undefined : stringifyIcebergJson(body));
    };
    const server = createServer(async (req, res) => {
      const url = new URL(req.url, 'http://127.0.0.1');
      const body = Buffer.concat(await Array.fromAsync(req)).toString();
      requests.push({ url, method: req.method, body, headers: req.headers });
      if (url.pathname === '/catalog/v1/config') {
        make(res, 200, {
          defaults: { prefix: 'default', merge: 'default' },
          overrides: { prefix: 'api tenant', merge: 'override' },
          'idempotency-key-lifetime': 'PT30M',
        });
        return;
      }
      const path =
        '/catalog/v1/api%20tenant/namespaces/sales%1FCity%20One/tables';
      if (url.pathname === path) {
        make(
          res,
          200,
          url.searchParams.get('pageToken') === 'next + /'
            ? { identifiers: [{ ...identifier, name: 'second' }] }
            : { identifiers: [identifier], 'next-page-token': 'next + /' },
        );
      } else if (url.pathname === path + '/a%2Bb' && req.method === 'POST') {
        if (body.includes('simulateAmbiguous')) {
          const attempt = requests.filter((request) =>
            request.body.includes('simulateAmbiguous'),
          ).length;
          if (attempt === 1) {
            make(res, 500, {
              error: {
                type: 'CommitStateUnknownException',
                message: 'unknown',
              },
            });
          } else {
            make(res, 429, {
              error: {
                type: 'TooManyRequestsException',
                message: 'rate limited',
              },
            });
          }
        } else {
          make(res, 200, envelope);
        }
      } else if (url.pathname === path + '/a%2Bb' && req.method === 'GET') {
        make(res, 200, {
          ...envelope,
          'read-restrictions': { 'row-filter': 'opaque' },
        });
      } else if (url.pathname === path + '/missing') {
        make(res, 404);
      } else {
        make(res, 403, {
          error: { type: 'ForbiddenException', message: 'denied' },
        });
      }
    });
    server.listen(0, '127.0.0.1');
    t.after(
      () =>
        new Promise((resolve) => {
          server.close(resolve);
          server.closeAllConnections();
        }),
    );
    await once(server, 'listening');
    const catalog = await RestCatalog.connect(
      `http://127.0.0.1:${server.address().port}/catalog`,
      {
        warehouse: 'fs://container/path',
        properties: {
          prefix: 'client-prefix',
          merge: 'client',
          client: 'true',
          'rest.client.max-retries': '1',
        },
        token: 'unit-test',
      },
    );
    assert.equal(catalog.properties.merge, 'override');
    assert.equal(catalog.properties.client, 'true');
    const tables = catalog.iterateTables(identifier.namespace, {
      pageSize: 1,
    });
    assert.equal(requests.length, 1);
    assert.deepEqual(await tables.next(), { value: identifier, done: false });
    assert.equal(requests.length, 2);
    assert.deepEqual(await Array.fromAsync(tables), [
      { ...identifier, name: 'second' },
    ]);
    assert.equal(
      requests[0].url.searchParams.get('warehouse'),
      'fs://container/path',
    );
    assert.equal(requests[1].url.searchParams.get('pageToken'), '');
    assert.equal(requests[1].url.searchParams.get('pageSize'), '1');
    assert.equal(requests[2].url.searchParams.get('pageToken'), 'next + /');
    assert.ok(
      requests.every(
        (request) => request.headers.authorization === 'Bearer unit-test',
      ),
    );
    const change = {
      identifier,
      requirements: [
        { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': id },
      ],
      updates: [{ action: 'set-properties', updates: { demo: 'true' } }],
    };
    const result = await catalog.commitTable(change);
    assert.equal(result.metadata['current-snapshot-id'], id);
    assert.equal(result.etag, '"version"');
    assert.match(requests.at(-1).body, /"snapshot-id":9223372036854775807/);
    assert.match(requests.at(-1).headers['idempotency-key'], /^[a-f\d-]{36}$/);
    await assert.rejects(
      catalog.commitTable({
        ...change,
        updates: [
          { action: 'set-properties', updates: { simulateAmbiguous: '1' } },
        ],
      }),
      (error) =>
        error instanceof RestCommitUnknownError &&
        error.cause instanceof RestCatalogError &&
        error.cause.status === 429,
    );
    const ambiguous = requests.filter((request) =>
      request.body.includes('simulateAmbiguous'),
    );
    assert.equal(ambiguous.length, 2);
    assert.equal(
      ambiguous[0].headers['idempotency-key'],
      ambiguous[1].headers['idempotency-key'],
    );
    assert.equal(
      await catalog.tableExists({
        namespace: identifier.namespace,
        name: 'missing',
      }),
      false,
    );
    await assert.rejects(
      catalog.dropNamespace(identifier.namespace),
      (error) =>
        error instanceof RestCatalogError &&
        error.status === 403 &&
        error.type === 'ForbiddenException',
    );
    await assert.rejects(catalog.openTable(identifier), /read restrictions/);
  },
);

test(
  'direct REST evolution uses table authorization without opening file I/O',
  async () => {
    let current = createMetadata('s3://warehouse/ns/table', schema, {
      properties: { owner: 'old' },
    });
    const restrictions = { 'row-filter': 'opaque' };
    const commits = [];
    const loaded = () =>
      response({
        metadata: current,
        'read-restrictions': restrictions,
        config: { token: 'table-token' },
      });
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      token: 'catalog-token',
      fileIO: () => assert.fail('opened file I/O for catalog metadata'),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(url.pathname, tablePath);
        if (request.method === 'GET') {
          assert.equal(
            request.headers.get('authorization'),
            'Bearer catalog-token',
          );
          return loaded();
        }
        assert.equal(request.method, 'POST');
        assert.equal(
          request.headers.get('authorization'),
          'Bearer table-token',
        );
        const commit = parseIcebergJson(request.body);
        commits.push(commit);
        if (commits.length === 1) {
          current = { ...current, properties: { state: 'ready' } };
          return new Response(null, { status: 503 });
        }
        return loaded();
      },
    });
    const updated = await catalog.updateProperties(
      identifier,
      { state: 'ready' },
      ['owner'],
    );
    assert.deepEqual(updated.metadata.properties, { state: 'ready' });
    assert.deepEqual(commits[0], {
      identifier,
      requirements: [
        { type: 'assert-table-uuid', uuid: current['table-uuid'] },
      ],
      updates: [
        { action: 'set-properties', updates: { state: 'ready' } },
        { action: 'remove-properties', removals: ['owner'] },
      ],
    });
    await catalog.updateProperties(identifier, { state: 'ready' }, ['owner']);
    assert.equal(commits.length, 1);
    await assert.rejects(
      catalog.updateProperties(identifier, { state: 'different' }),
      RestCommitUnknownError,
    );
    assert.equal(commits.length, 2);
  },
);

test('REST table-property updates retry conflicts by default', async () => {
  for (const disabled of [false, true]) {
    const properties = {
      obsolete: 'remove me',
      ...(disabled && { 'commit.retry.num-retries': '0' }),
    };
    const state = createMetadata(location, schema, { properties });
    let loads = 0;
    let commits = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(url.pathname, tablePath);
        if (request.method === 'GET') {
          loads++;
        } else if (++commits === 1) {
          state.properties.concurrent = 'keep me';
          return new Response(null, { status: 409 });
        } else {
          assert.equal(loads, 2);
          assert.deepEqual(parseIcebergJson(request.body).updates, [
            { action: 'set-properties', updates: { added: 'yes' } },
            { action: 'remove-properties', removals: ['obsolete'] },
          ]);
          state.properties.added = 'yes';
          delete state.properties.obsolete;
        }
        return response({ ...envelope, metadata: state });
      },
    });
    const update = catalog.updateProperties(identifier, { added: 'yes' }, [
      'obsolete',
    ]);
    if (disabled) {
      await assert.rejects(update, { status: 409 });
      assert.equal(loads, 1);
      assert.equal(commits, 1);
    } else {
      const committed = await update;
      assert.deepEqual(committed.metadata.properties, {
        concurrent: 'keep me',
        added: 'yes',
      });
      assert.equal(commits, 2);
    }
  }
});

test('REST table handle edits reject a replacement before and during retry',
  async () => {
    const original = createMetadata(location, schema, {
      properties: {
        'commit.retry.min-wait-ms': '0',
        'commit.retry.max-wait-ms': '0',
      },
    });
    const replacement = createMetadata(location, schema);
    let current = original;
    let commits = 0;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(url.pathname, tablePath);
        if (request.method === 'POST') {
          commits++;
          assert.deepEqual(parseIcebergJson(request.body).requirements, [
            { type: 'assert-table-uuid', uuid: original['table-uuid'] },
          ]);
          current = replacement;
          return new Response(null, { status: 409 });
        }
        return response({ ...envelope, metadata: current });
      },
    });
    const table = await catalog.loadTable(identifier);
    const replaced = { icebergCode: 'COMMIT_BASE_REPLACED' };
    await assert.rejects(table.updateProperties({ owner: 'new' }), replaced);
    await assert.rejects(table.updateProperties({ owner: 'other' }), replaced);
    await assert.rejects(table.updateSchema(schema), replaced);
    await assert.rejects(table.updatePartitionSpec([]), replaced);
    assert.equal(commits, 1);
  });

test('REST metadata edits validate and publish table locations and specs',
  async () => {
    let current = createMetadata('s3://warehouse/ns/table', schema, {
      formatVersion: 2,
    });
    let revision = 1;
    const commits = [];
    const currentResponse = () => response({
      metadata: current,
      'metadata-location': `${current.location}/metadata/v${revision}.json`,
    });
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      fileIO: () => assert.fail('opened storage for metadata edits'),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        if (request.method === 'GET') {
          return currentResponse();
        }
        const commit = parseIcebergJson(request.body);
        commits.push(commit);
        current = applyTableCommit(
          current,
          commit.requirements,
          commit.updates,
        );
        revision++;
        return currentResponse();
      },
    });
    const nextLocation = 's3://warehouse/ns/renamed';
    await assert.rejects(
      catalog.updateLocation(identifier, 'relative/table'),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    const relocated = await catalog.updateLocation(identifier, nextLocation);
    assert.equal(relocated.metadata.location, nextLocation);
    assert.deepEqual(commits[0].updates, [
      { action: 'set-location', location: nextLocation },
    ]);
    await catalog.updateLocation(identifier, nextLocation);
    assert.equal(commits.length, 1);

    await assert.rejects(
      catalog.updatePartitionSpec(identifier, [{
        'source-id': 1,
        name: 'by_id',
        transform: 'identity',
      }], { expectedSpecId: 10 }),
      { icebergCode: 'COMMIT_CONFLICT' },
    );
    const fields = [{
      'source-id': 1,
      name: 'by_id',
      transform: 'identity',
    }];
    const updated = await catalog.updatePartitionSpec(identifier, fields, {
      expectedSpecId: 0,
    });
    assert.equal(updated.metadata['default-spec-id'], 1);
    assert.deepEqual(commits[1].updates.map(({ action }) => action), [
      'add-spec', 'set-default-spec',
    ]);
    await catalog.updatePartitionSpec(identifier, fields, {
      expectedSpecId: 1,
    });
    assert.equal(commits.length, 2);
  });

test('REST populated v4 location changes require an atomic rebase guard',
  async () => {
    const current = {
      ...createMetadata('s3://warehouse/ns/table', schema, {
        formatVersion: 4,
      }),
      'current-snapshot-id': 1n,
      'last-sequence-number': 1n,
      snapshots: [{
        'snapshot-id': 1n,
        'sequence-number': 1n,
        'timestamp-ms': 1,
        'schema-id': 0,
        'first-row-id': 0n,
        'added-rows': 0n,
        'root-manifest': 'metadata/root.parquet',
        'root-size-in-bytes': 1n,
        summary: { operation: 'append' },
      }],
    };
    const options = {
      async fetch(url) {
        return response(url.pathname === '/v1/config' ? {} : {
          metadata: current,
          'metadata-location': current.location + '/metadata/v1.json',
        });
      },
    };
    const unguarded = await RestCatalog.connect(
      'https://catalog.invalid', options,
    );
    await assert.rejects(
      unguarded.updateLocation(identifier, 's3://warehouse/ns/new'),
      { icebergCode: 'UNSUPPORTED_FEATURE' },
    );
    await assert.rejects(
      unguarded.updateLocation(
        identifier,
        's3://warehouse/ns/new',
        { relativePaths: 'rebase' },
      ),
      { icebergCode: 'UNSUPPORTED_FEATURE' },
    );
  });

test('REST batch validates declarations before preparing writes', async () => {
  async function connect(endpoints) {
    return RestCatalog.connect('http://catalog.invalid', {
      async fetch(url) {
        assert.equal(url.pathname, '/v1/config');
        return response({ endpoints });
      },
    });
  }
  const work = () => assert.fail('invalid declaration ran the callback');
  const enabled = await connect(['POST /v1/{prefix}/transactions/commit']);
  await assert.rejects(enabled.transaction([], work), /at least one table/);
  await assert.rejects(
    enabled.transaction([identifier, { ...identifier }], work),
    /declared twice/,
  );
  const disabled = await connect([]);
  await assert.rejects(
    disabled.transaction([identifier], work),
    /does not advertise multi-table commits/,
  );
});

test(
  'REST batch closes drafts and retains files for an incompletely verified commit',
  async () => {
    const ids = ['left', 'right'].map((name) => ({
      namespace: ['warehouse'],
      name,
    }));
    const states = new Map(
      ids.map((id) => {
        const location = 'memory://warehouse/' + id.name;
        return [
          id.name,
          {
            metadata: createMetadata(location, schema, {
              formatVersion: 3,
              properties: { 'commit.status-check.min-wait-ms': '0' },
            }),
            'metadata-location': location + '/metadata/previous.json',
            config: { token: id.name + '-table-token' },
          },
        ];
      }),
    );
    const files = new Map();
    const writes = [];
    let posts = 0;
    let applyRequest;
    let statusCode = 503;
    const stale = new Map();
    let statusReads = 0;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      token: 'catalog-token',
      fileIO: ({ config }) => ({
        async read(path) {
          assert.ok(files.has(path), 'missing ' + path);
          return files.get(path);
        },
        async write(path, bytes) {
          assert.equal(files.has(path), false);
          files.set(path, bytes);
          writes.push({ path, token: config.token });
        },
        async delete(path) {
          files.delete(path);
        },
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({
            overrides: { prefix: 'tenant' },
            endpoints: ['POST /v1/{prefix}/transactions/commit'],
          });
        }
        assert.equal(
          request.headers.get('authorization'),
          'Bearer catalog-token',
        );
        if (request.method === 'GET') {
          const name = url.pathname.split('/').at(-1);
          if (posts === 3 && url.searchParams.get('snapshots') === 'all') {
            statusReads++;
          }
          const before = stale.get(name);
          if (before) {
            stale.delete(name);
          }
          return response(before ?? states.get(name));
        }
        assert.equal(url.pathname, '/v1/tenant/transactions/commit');
        posts++;
        applyRequest();
        return new Response(null, { status: statusCode });
      },
    });
    let saved;
    await catalog.transaction(ids, (tx) => {
      saved = tx;
      assert.throws(
        () => tx.table({ namespace: ['other'], name: 'left' }),
        /was not declared/,
      );
    });
    assert.throws(() => saved.table(ids[0]), /transaction is closed/);
    assert.equal(posts, 0);
    await assert.rejects(
      catalog.transaction(ids, async (tx) => {
        await tx.table(ids[0]).append([{ id: 1n }]);
        throw new Error('callback aborted');
      }),
      /callback aborted/,
    );
    assert.ok(writes.length > 0);
    assert.equal(files.size, 0);
    assert.equal(posts, 0);
    writes.length = 0;

    await assert.rejects(
      catalog.transaction(ids, async (tx) => {
        await tx.table(ids[0]).append([{ id: 2n }]);
        await tx.table(ids[1]).append([{ id: 3n }]);
        const visible = tx.table(ids[0]).table.metadata;
        applyRequest = () => {
          states.get('left').metadata = visible;
        };
      }),
      RestCommitUnknownError,
    );
    assert.deepEqual(
      new Set(writes.map((write) => write.token)),
      new Set(['left-table-token', 'right-table-token']),
    );
    assert.ok(writes.length >= 6);
    assert.ok(writes.every((write) => files.has(write.path)));
    assert.equal(posts, 1);
    assert.deepEqual(
      await Array.fromAsync((await catalog.openTable(ids[0])).scan()),
      [{ id: 2n }],
    );

    await assert.rejects(
      catalog.transaction(ids, (tx) => {
        for (const id of ids) {
          tx.table(id).updateProperties({ status: 'done' });
        }
        applyRequest = () => {
          for (const value of states.values()) {
            value.metadata.properties = {
              ...value.metadata.properties,
              status: 'done',
            };
          }
        };
      }),
      RestCommitUnknownError,
    );
    assert.equal(posts, 2);
    assert.ok(writes.every((write) => files.has(write.path)));

    statusCode = 204;
    statusReads = 0;
    const result = await catalog.transaction(ids, async (tx) => {
      for (const id of ids) {
        await tx.table(id).append([{ id: 50n }], { engineName: id.name });
      }
      const staged = ids.map((id) => tx.table(id).table.metadata);
      applyRequest = () => {
        for (const [index, id] of ids.entries()) {
          const table = states.get(id.name);
          stale.set(id.name, { ...table });
          table.metadata = staged[index];
        }
      };
    });
    assert.equal(posts, 3);
    assert.equal(statusReads, 4);
    assert.deepEqual(
      result.map((table) => table.metadata.snapshots.length),
      [2, 1],
    );
    assert.deepEqual(
      result.map(
        (table) => table.metadata.snapshots.at(-1).summary['engine-name'],
      ),
      ['left', 'right'],
    );
  },
);

test(
  'REST low-level commits accept an explicit token without loading a staged table',
  async () => {
    const change = {
      identifier,
      requirements: [{ type: 'assert-create' }],
      updates: [],
    };
    let commits = 0;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      token: 'catalog-token',
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(url.pathname, tablePath);
        assert.equal(request.method, 'POST');
        assert.equal(
          request.headers.get('authorization'),
          'Bearer staged-token',
        );
        assert.deepEqual(parseIcebergJson(request.body), change);
        commits++;
        return response(envelope);
      },
    });
    assert.equal(
      (await catalog.commitTable(change, { token: 'staged-token' }))
        .metadataLocation,
      envelope['metadata-location'],
    );
    assert.equal(commits, 1);
  },
);

for (const encryption of [undefined, fixtureEncryption]) {
  const label = encryption ? 'Encrypted REST append' : 'REST append';
  test(
    `${label}` +
      ' retries known conflicts and preserves files when commit ' +
      'outcome is unknown',
    async () => {
      await verifyAppendRecovery(encryption);
    },
  );
}

test('REST imports external data files and keeps empty appends unchanged',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-file-append-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const local = await LocalTable.create(join(root, 'table'), schema, {
      formatVersion: 2,
    });
    const source = join(root, 'source.avro');
    await writeFile(source, encodeRows(schema, [{ id: 42n }]));
    const file = await local.describeDataFile(source);
    let metadata = local.metadata;
    let revision = 1;
    let commits = 0;
    const current = () => response({
      metadata,
      'metadata-location': `${metadata.location}/metadata/v${revision}.json`,
    });
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      fileIO: () => localFileIO,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        if (request.method === 'GET') {
          return current();
        }
        const commit = parseIcebergJson(request.body);
        metadata = applyTableCommit(
          metadata, commit.requirements, commit.updates,
        );
        revision++;
        commits++;
        return current();
      },
    });
    const id = { namespace: ['sales'], name: 'external-files' };
    const before = await catalog.openTable(id);
    const unchanged = await catalog.appendFiles(id, []);
    assert.equal(unchanged.metadataLocation, before.metadataLocation);
    assert.equal(commits, 0);

    const appended = await catalog.appendFiles(id, [file]);
    assert.equal(commits, 1);
    assert.equal(appended.metadata.snapshots.length, 1);

    const manifestSource = join(root, 'manifest-source.avro');
    await writeFile(manifestSource, encodeRows(schema, [{ id: 43n }]));
    const manifestFile = await local.describeDataFile(manifestSource);
    const manifestPath = join(root, 'incoming.manifest.avro');
    const manifest = encodeManifest({
      version: 2,
      schema,
      spec: { 'spec-id': 0, fields: [] },
      content: ManifestContent.Data,
    }, [{
      status: EntryStatus.Added,
      snapshotId: null,
      dataSequenceNumber: null,
      fileSequenceNumber: null,
      file: { ...manifestFile, content: FileContent.Data },
    }]);
    await writeFile(manifestPath, manifest);
    const manifested = await catalog.appendManifests(id, [
      pathToFileURL(manifestPath).href,
    ]);
    assert.equal(commits, 2);
    assert.equal(manifested.metadata.snapshots.length, 2);
    const imported = await catalog.openTable(id);
    const rows = await Array.fromAsync(imported.scan());
    assert.deepEqual(rows.map(({ id: value }) => value).sort((a, b) =>
      a < b ? -1 : 1), [42n, 43n]);

    const empty = await catalog.append(id, []);
    assert.equal(empty.metadataLocation, manifested.metadataLocation);
    const checkpoint = await catalog.append(id, [], {
      commitEmpty: true,
      snapshotSummary: { 'test-checkpoint': '1' },
    });
    assert.equal(commits, 3);
    const snapshot = checkpoint.metadata.snapshots.at(-1);
    assert.equal(snapshot.summary['test-checkpoint'], '1');
    assert.equal(snapshot['parent-snapshot-id'],
      manifested.metadata['current-snapshot-id']);
    const retained = await catalog.openTable(id);
    assert.deepEqual(
      (await Array.fromAsync(retained.scan(), ({ id }) => id)).sort(),
      [42n, 43n],
    );
  },
);

async function verifyAppendRecovery(encryption) {
  const files = new Map();
  const fileTokens = new Map();
  const io = {
    async read(path) {
      const bytes = files.get(path);
      if (!bytes) {
        throw new Error('Missing ' + path);
      }
      return bytes;
    },
    async write(path, bytes) {
      assert.equal(files.has(path), false);
      files.set(path, bytes);
    },
    async delete(path) {
      files.delete(path);
    },
  };
  const state = createMetadata('memory://tables/events', schema, {
    formatVersion: 3,
    properties: encryption
      ? {
          'write.data.path': 'memory://data/events',
          'write.metadata.path': 'memory://metadata/events',
          'encryption.key-id': fixtureMasterKeyId,
        }
      : {
          'write.data.path': 'files/data',
          'write.metadata.path': 'files/metadata',
        },
  });
  let failures = 0;
  let malformedKeys = false;
  let responseMode = 'conflict';
  let tableToken = 'initial-table-token';
  const result = (status, body) =>
    new Response(stringifyIcebergJson(body), { status });
  const loaded = () => ({
    metadata: malformedKeys ? { ...state, 'encryption-keys': {} } : state,
    'metadata-location': 'memory://metadata/table.json',
    config: { token: tableToken },
  });
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    token: 'catalog-token',
    fileIO: ({ config }) => ({
      ...io,
      async write(path, bytes) {
        await io.write(path, bytes);
        fileTokens.set(path, config.token);
      },
    }),
    fetch: async (url, request) => {
      if (url.pathname === '/v1/config') {
        return result(200, {});
      }
      if (request.method === 'GET') {
        assert.equal(
          request.headers.get('authorization'),
          'Bearer catalog-token',
        );
        return result(200, loaded());
      }
      assert.equal(
        request.headers.get('authorization'),
        'Bearer ' + tableToken,
      );
      const body = parseIcebergJson(request.body);
      const candidate = body.updates.at(-2).snapshot;
      const keys = body.updates.slice(0, -2).map((update) => {
        assert.equal(update.action, 'add-encryption-key');
        return update['encryption-key'];
      });
      assert.deepEqual(
        body.updates.slice(-2).map((update) => update.action),
        ['add-snapshot', 'set-snapshot-ref'],
      );
      if (encryption) {
        assert.equal(keys.length, state['encryption-keys'] ? 1 : 2);
        assert.equal(keys.at(-1)['key-id'], candidate['key-id']);
        const metadataKey = keys[0].properties?.KEY_TIMESTAMP
          ? keys[0]
          : state['encryption-keys'][0];
        assert.equal(keys.at(-1)['encrypted-by-id'], metadataKey['key-id']);
        assert.equal(metadataKey['encrypted-by-id'], fixtureMasterKeyId);
        assert.equal(magic(files.get(candidate['manifest-list'])), 'AGS1');
      } else {
        assert.deepEqual(keys, []);
      }
      assert.equal(body.requirements[0].uuid, state['table-uuid']);
      const requiredSnapshot = body.requirements[1]['snapshot-id'];
      assert.equal(
        requiredSnapshot === null ? null : BigInt(requiredSnapshot),
        state['current-snapshot-id'] === -1n
          ? null
          : state['current-snapshot-id'],
      );
      assert.equal(candidate['first-row-id'], Number(state['next-row-id']));
      if (responseMode === 'conflict' && failures++ === 0) {
        tableToken = 'refreshed-table-token';
        return result(409, {
          error: { type: 'CommitFailedException', message: 'retry' },
        });
      }
      if (responseMode === 'denied') {
        return result(403, {
          error: { type: 'ForbiddenException', message: 'denied' },
        });
      }
      if (responseMode === 'unknown') {
        return result(500, {
          error: { type: 'CommitStateUnknownException', message: 'unknown' },
        });
      }
      const newId = BigInt(candidate['snapshot-id']);
      state['last-sequence-number'] = BigInt(candidate['sequence-number']);
      state['current-snapshot-id'] = newId;
      state['next-row-id'] += BigInt(candidate['added-rows']);
      state.snapshots.push(candidate);
      state.refs.main = { type: 'branch', 'snapshot-id': newId };
      if (keys.length && responseMode !== 'snapshot-without-keys') {
        (state['encryption-keys'] ??= []).push(...keys);
      }
      if (responseMode === 'snapshot-with-malformed-keys') {
        malformedKeys = true;
      }
      if (responseMode === 'committed-but-no-reply') {
        return result(503, {
          error: {
            type: 'ServiceUnavailableException',
            message: 'no commit response',
          },
        });
      }
      return result(200, loaded());
    },
  });
  if (encryption) {
    await assert.rejects(
      catalog.append(identifier, [{ id: 3n }]),
      /Encrypted writes require/,
    );
    assert.equal(files.size, 0);
  }
  const first = await catalog.append(identifier, [{ id: 4n }], {
    encryption,
    engineName: 'fixture',
    engineVersion: '1.0',
  });
  assert.equal(first.metadata['next-row-id'], 1n);
  assert.equal(first.metadata.snapshots[0].summary['total-records'], '1');
  assert.equal(first.metadata.snapshots[0].summary['total-data-files'], '1');
  assert.equal(first.metadata.snapshots[0].summary['engine-name'], 'fixture');
  assert.equal(first.metadata.snapshots[0].summary['engine-version'], '1.0');
  assert.equal(files.size, 3);
  assert.equal(
    fileTokens.get(first.metadata.snapshots[0]['manifest-list']),
    'refreshed-table-token',
  );
  const dataPrefix = encryption
    ? 'memory://data/events/'
    : state.location + '/files/data/';
  const metadataPrefix = encryption
    ? 'memory://metadata/events/'
    : state.location + '/files/metadata/';
  assert.equal(
    [...files.keys()].filter((path) => path.startsWith(dataPrefix)).length,
    1,
  );
  assert.equal(
    [...files.keys()].filter((path) => path.startsWith(metadataPrefix)).length,
    2,
  );
  if (encryption) {
    assert.deepEqual([...files.values()].map(magic).sort(), [
      'AGS1',
      'AGS1',
      'PARE',
    ]);
    assert.equal(first.metadata['encryption-keys'].length, 2);
  }
  responseMode = 'committed-but-no-reply';
  const recovered = await catalog.append(identifier, [{ id: 5n }], {
    format: 'avro',
    encryption,
  });
  assert.equal(recovered.metadata['next-row-id'], 2n);
  assert.equal(recovered.metadata.snapshots[1].summary['total-records'], '2');
  assert.equal(
    recovered.metadata.snapshots[1].summary['total-data-files'],
    '2',
  );
  assert.equal(
    recovered.metadata.snapshots[1].summary['engine-name'],
    undefined,
  );
  assert.equal(files.size, 6);
  const opened = await catalog.openTable(identifier);
  assert.deepEqual(
    (await Array.fromAsync(opened.scan({ encryption })))
      .map((row) => row.id)
      .sort(),
    [4n, 5n],
  );
  if (encryption) {
    assert.equal(recovered.metadata['encryption-keys'].length, 3);
  }
  responseMode = 'denied';
  await assert.rejects(
    catalog.append(identifier, [{ id: 6n }], { encryption }),
    RestCatalogError,
  );
  assert.equal(files.size, 6);
  responseMode = 'unknown';
  await assert.rejects(
    catalog.append(identifier, [{ id: 6n }], { encryption }),
    RestCommitUnknownError,
  );
  assert.equal(files.size, 9);
  if (encryption) {
    responseMode = 'snapshot-with-malformed-keys';
    await assert.rejects(
      catalog.append(identifier, [{ id: 7n }], { encryption }),
      RestCommitUnknownError,
    );
    assert.equal(files.size, 12);
    malformedKeys = false;
    responseMode = 'snapshot-without-keys';
    await assert.rejects(
      catalog.append(identifier, [{ id: 8n }], { encryption }),
      RestCommitUnknownError,
    );
    assert.equal(files.size, 15);
  }
}

function magic(bytes) {
  return Buffer.from(bytes.subarray(0, 4)).toString('ascii');
}

test('REST guards empty v4 moves against a concurrent first snapshot',
  async () => {
    const metadata = createMetadata('s3://warehouse/ns/table', schema, {
      formatVersion: 4,
    });
    const revision = metadata.location + '/metadata/v1.json';
    const next = 's3://warehouse/ns/moved';
    const commits = [];
    const fetch = async (url, request) => {
      if (url.pathname === '/v1/config') { return response({}); }
      if (request.method === 'GET') {
        return response({ metadata, 'metadata-location': revision });
      }
      commits.push(parseIcebergJson(request.body));
      return new Response(null, { status: 409 });
    };
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      fetch,
    });
    await assert.rejects(catalog.updateLocation(identifier, next), {
      icebergCode: 'UNSUPPORTED_FEATURE',
    });
    assert.equal(commits.length, 0);
    const guarded = await RestCatalog.connect('https://catalog.invalid', {
      fetch,
      metadataLocationGuard: (value) => ({ type: 'assert-revision', value }),
    });
    await assert.rejects(guarded.updateLocation(identifier, next));
    assert.equal(commits.length, 1);
    assert.equal(commits[0]['expected-metadata-location'], revision);
    assert.deepEqual(commits[0].requirements, [
      { type: 'assert-table-uuid', uuid: metadata['table-uuid'] },
      { type: 'assert-revision', value: revision },
    ]);
  });
