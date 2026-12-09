import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  dropTable,
  handleMetricsReport,
  headNamespace,
  headTable,
  loadCredentials,
  loadTable,
  unregisterTable,
} from '../../dist/catalog/server/rest/table/actions.js';

const identifier = { namespace: ['events'], name: 'records' };
const metadata = {
  'format-version': 2,
  location: 'file:///warehouse/events/records',
  'current-snapshot-id': 2n,
  snapshots: [
    { 'snapshot-id': 1n },
    { 'snapshot-id': 2n },
    { 'snapshot-id': 3n },
  ],
  refs: { main: { 'snapshot-id': 1n } },
};

function context(catalog, options = {}) {
  return {
    catalog,
    options: { allowUnauthenticated: true, ...options },
    basePath: '/v1',
    prefixSegments: [],
    separator: '\x1f',
    pageSize: 10,
    maxRequestBytes: 1024 * 1024,
    defaults: {},
    overrides: {},
    advertised: [],
    scanPlanBatchSize: 10,
    scanPlanLifetimeMs: 60_000,
  };
}

const actionState = () => ({ value: '' });
const request = (url, method = 'GET', body, headers = {}) => new Request(
  url,
  {
    method,
    headers: {
      ...(body !== undefined && { 'content-type': 'application/json' }),
      ...headers,
    },
    ...(body !== undefined && { body: JSON.stringify(body) }),
  },
);

test('checks namespace and table access for HEAD requests', async () => {
  const namespace = ['events'];
  const calls = [];
  const catalog = {
    async loadNamespace(value) {
      calls.push(['namespace', value]);
      return {};
    },
    async loadTable(value, options) {
      calls.push(['table', value, options]);
      return {};
    },
  };
  const ctx = context(catalog);
  const authorize = async (_ctx, _req, _state, action, resource) => {
    calls.push(['authorize', action, resource]);
  };
  const namespaceResponse = await headNamespace(
    ctx,
    request('http://catalog.invalid/v1/namespaces/events', 'HEAD'),
    namespace,
    actionState(),
    authorize,
  );
  const tableResponse = await headTable(
    ctx,
    request('http://catalog.invalid/v1/namespaces/events/tables/records',
      'HEAD'),
    identifier,
    actionState(),
    authorize,
  );

  assert.equal(namespaceResponse.status, 204);
  assert.equal(tableResponse.status, 204);
  assert.deepEqual(calls.map(([kind]) => kind), [
    'authorize', 'namespace', 'authorize', 'table',
  ]);
  assert.equal(calls[0][1], 'namespace.read');
  assert.equal(calls[2][1], 'table.read');
});

test('filters table snapshots to refs and rejects unknown snapshot modes',
  async () => {
  const ctx = context({
    async loadTable() {
      return { metadata, metadataLocation: 'file:///metadata.json' };
    },
  });
  const authorize = async () => {};
  const refs = await loadTable(
    ctx,
    request('http://catalog.invalid/v1/tables/records?snapshots=refs'),
    identifier,
    actionState(),
    authorize,
  );
  const body = await refs.json();
  assert.deepEqual(
    body.metadata.snapshots.map(({ 'snapshot-id': id }) => id),
    [1, 2],
  );

  const all = await loadTable(
    ctx,
    request('http://catalog.invalid/v1/tables/records?snapshots=ALL'),
    identifier,
    actionState(),
    authorize,
  );
  assert.equal((await all.json()).metadata.snapshots.length, 3);
  await assert.rejects(
    loadTable(
      ctx,
      request('http://catalog.invalid/v1/tables/records?snapshots=latest'),
      identifier,
      actionState(),
      authorize,
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  },
);

test('drops or purges tables only after the matching authorization', async () => {
  const calls = [];
  const ctx = context({
    async dropTable(id, options) {
      calls.push(['drop', id, options]);
      return true;
    },
  });
  const authorize = async (_ctx, _req, _state, action) => {
    calls.push(['authorize', action]);
  };
  const normal = await dropTable(
    ctx,
    request('http://catalog.invalid/v1/tables/records', 'DELETE'),
    new URL('http://catalog.invalid/v1/tables/records'),
    identifier,
    actionState(),
    authorize,
  );
  assert.equal(normal.status, 204);
  assert.deepEqual(calls, [
    ['authorize', 'table.drop'],
    ['drop', identifier, { purge: false, removeResourceGrants: false }],
  ]);

  calls.length = 0;
  const purged = await dropTable(
    ctx,
    request('http://catalog.invalid/v1/tables/records?purgeRequested=true',
      'DELETE'),
    new URL('http://catalog.invalid/v1/tables/records?purgeRequested=true'),
    identifier,
    actionState(),
    authorize,
  );
  assert.equal(purged.status, 204);
  assert.deepEqual(calls, [
    ['authorize', 'table.drop'],
    ['authorize', 'table.purge'],
    ['drop', identifier, { purge: true, removeResourceGrants: false }],
  ]);
});

test('soft-deletes with retention and reports missing or unsupported tables',
  async () => {
  let deleted;
  const authorize = async () => {};
  const softContext = context({
    async loadTable() {
      return { metadata, metadataLocation: 'file:///warehouse/metadata.json' };
    },
    async softDeleteTabular(id, kind, expiresAt) {
      deleted = { id, kind, expiresAt };
      return true;
    },
  }, { softDelete: { retentionMs: 5_000 } });
  const start = Date.now();
  const response = await dropTable(
    softContext,
    request('http://catalog.invalid/v1/tables/records', 'DELETE'),
    new URL('http://catalog.invalid/v1/tables/records'),
    identifier,
    actionState(),
    authorize,
  );
  assert.equal(response.status, 204);
  assert.equal(deleted.id, identifier);
  assert.equal(deleted.kind, 'table');
  assert.ok(deleted.expiresAt >= start + 5_000);

  const missing = context({
    async loadTable() {
      return { metadata, metadataLocation: 'file:///warehouse/metadata.json' };
    },
    async softDeleteTabular() { return false; },
  }, { softDelete: { retentionMs: 5_000 } });
  await assert.rejects(
    dropTable(
      missing,
      request('http://catalog.invalid/v1/tables/records', 'DELETE'),
      new URL('http://catalog.invalid/v1/tables/records'),
      identifier,
      actionState(),
      authorize,
    ),
    { icebergCode: 'CATALOG_NOT_FOUND' },
  );

  const unsupported = context({}, { softDelete: { retentionMs: 5_000 } });
  await assert.rejects(
    dropTable(
      unsupported,
      request('http://catalog.invalid/v1/tables/records', 'DELETE'),
      new URL('http://catalog.invalid/v1/tables/records'),
      identifier,
      actionState(),
      authorize,
    ),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  },
);

test('validates purge query and reports catalog drop failures', async () => {
  const calls = [];
  const authorize = async () => calls.push('authorize');
  const ctx = context({ async dropTable() { return false; } });
  const url = new URL(
    'http://catalog.invalid/tables/records?purgeRequested=yes',
  );
  await assert.rejects(
    dropTable(
      ctx,
      request(url, 'DELETE'),
      url,
      identifier,
      actionState(),
      authorize,
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.deepEqual(calls, []);

  const normalUrl = new URL('http://catalog.invalid/tables/records');
  await assert.rejects(
    dropTable(
      ctx,
      request(normalUrl, 'DELETE'),
      normalUrl,
      identifier,
      actionState(),
      authorize,
    ),
    { icebergCode: 'CATALOG_NOT_FOUND' },
  );
});

test('returns the metadata location when unregistering a table', async () => {
  const ctx = context({
    async unregisterTable() {
      return { metadata, metadataLocation: 'file:///metadata.json' };
    },
  });
  const response = await unregisterTable(
    ctx,
    request('http://catalog.invalid/tables/records', 'POST'),
    identifier,
    actionState(),
    async () => {},
  );

  assert.equal(response.status, 200);
  const body = await response.json();
  assert.equal(body['metadata-location'], 'file:///metadata.json');
  assert.equal(body.metadata.location, metadata.location);
});

test('validates and reports scan metrics for an existing table', async () => {
  const calls = [];
  const ctx = context({
    async loadTable(id, options) {
      calls.push(['load', id, options]);
      return { metadata };
    },
  }, {
    async reportMetrics(value) {
      calls.push(['report', value]);
    },
  });
  const report = {
    'report-type': 'scan-report',
    'table-name': 'events.records',
    'snapshot-id': 2,
    metrics: { rows: { unit: 'count', value: 12 } },
    filter: true,
    'schema-id': 0,
    'projected-field-ids': [1],
    'projected-field-names': ['id'],
    metadata: { query: 'daily' },
  };
  const response = await handleMetricsReport(
    ctx,
    request('http://catalog.invalid/tables/records/metrics', 'POST', report),
    identifier,
    actionState(),
    async () => {},
  );
  assert.equal(response.status, 204);
  assert.equal(calls[0][0], 'load');
  assert.deepEqual(calls[1][1].report.metrics.rows, {
    unit: 'count', value: 12n,
  });

  const disabled = context({ async loadTable() { return { metadata }; } });
  await assert.rejects(
    handleMetricsReport(
      disabled,
      request('http://catalog.invalid/tables/records/metrics', 'POST', report),
      identifier,
      actionState(),
      async () => {},
    ),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
});

test('loads credential refreshes from table metadata', async () => {
  const calls = [];
  const ctx = context({
    async loadTable() { return { metadata }; },
  }, {
    authorize: async ({ action }) => action === 'table.data.write',
    async loadStorageCredentials(value) {
      calls.push(value);
      return [{
        prefix: 's3://warehouse/events/',
        config: {
          's3.access-key-id': 'access',
          's3.secret-access-key': 'secret',
          's3.session-token': 'token',
        },
      }];
    },
  });
  const response = await loadCredentials(
    ctx,
    request(
      'http://catalog.invalid/v1/namespaces/events/tables/records/' +
        'credentials?planId=plan-1',
    ),
    new URL('http://catalog.invalid/v1/namespaces/events/tables/records/' +
      'credentials?planId=plan-1'),
    identifier,
    actionState(),
  );

  assert.equal(response.status, 200);
  assert.equal(calls[0].access, 'read-write');
  assert.equal(calls[0].planId, 'plan-1');
  assert.equal(
    (await response.json())['storage-credentials'][0].config[
      's3.session-token'
    ],
    'token',
  );
});
