import assert from 'node:assert/strict';
import { test } from 'node:test';
import { routeViewNamespace, registerView, renameView } from
  '../../../dist/catalog/server/rest/table/views.js';
import { parseViewMetadataObject } from '../../../dist/catalog/view.js';
import { stringifyIcebergJson } from '../../../dist/index.js';

const namespace = ['analytics'];
const id = { namespace, name: 'sample' };
const viewUuid = '8f775f42-880d-4b03-a637-27ca3ab067c1';
const metadataLocation =
  'file:///warehouse/views/sample/metadata/00000.metadata.json';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function metadata(properties = {}) {
  return parseViewMetadataObject({
    'view-uuid': viewUuid,
    'format-version': 1,
    location: 'file:///warehouse/views/sample',
    schemas: [schema],
    'current-version-id': 1,
    properties,
    versions: [{
      'version-id': 1,
      'schema-id': 0,
      'timestamp-ms': 1n,
      summary: {},
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT id',
      }],
      'default-namespace': namespace,
    }],
    'version-log': [{ 'timestamp-ms': 1n, 'version-id': 1 }],
  });
}

function context(catalog, options = {}) {
  return {
    catalog,
    options: { allowUnauthenticated: true, ...options },
    basePath: '/v1',
    prefixSegments: [],
    separator: '.',
    pageSize: 10,
    maxRequestBytes: 1024 * 1024,
    defaults: {},
    overrides: {},
    advertised: [],
    scanPlanBatchSize: 10,
    scanPlanLifetimeMs: 60_000,
  };
}

function request(url, method = 'GET', body) {
  return new Request(url, {
    method,
    ...(body !== undefined && {
      headers: { 'content-type': 'application/json' },
      body: stringifyIcebergJson(body),
    }),
  });
}

function route(ctx, url, method, segments, body) {
  const input = request(url, method, body);
  return routeViewNamespace(
    ctx,
    input,
    new URL(url),
    method,
    namespace,
    segments,
    { value: '' },
  );
}

const responseView = (value = metadata()) => ({
  metadata: value,
  metadataLocation,
});

test('lists views and serves GET and HEAD requests', async () => {
  const catalog = {
    listViews: async () => [id],
    loadView: async () => responseView(),
  };
  const ctx = context(catalog);
  const collection = await route(
    ctx,
    'http://catalog.invalid/v1/namespaces/analytics/views',
    'GET',
    ['views'],
  );
  assert.deepEqual((await collection.json()).identifiers, [
    { namespace, name: 'sample' },
  ]);

  const detailUrl =
    'http://catalog.invalid/v1/namespaces/analytics/views/sample';
  const detail = await route(ctx, detailUrl, 'GET', ['views', 'sample']);
  assert.equal(detail.status, 200);
  assert.equal((await detail.json())['metadata-location'], metadataLocation);
  const head = await route(ctx, detailUrl, 'HEAD', ['views', 'sample']);
  assert.equal(head.status, 204);
});

test(
  'creates views with catalog defaults and registers existing metadata',
  async () => {
  let created;
  let registered;
  const catalog = {
    async loadNamespace(value) {
      assert.deepEqual(value, namespace);
      return {};
    },
    async createView(identifier, definition) {
      created = { identifier, definition };
      return responseView();
    },
    async registerView(identifier, location) {
      registered = { identifier, location };
      return responseView();
    },
  };
  const ctx = context(catalog);
  ctx.defaults = {
    'view-default.owner': 'catalog',
    'view-override.owner': 'team',
  };
  const definition = {
    schema,
    'view-version': {
      representations: [{ type: 'sql', dialect: 'spark', sql: 'SELECT id' }],
      'default-namespace': namespace,
      summary: { purpose: 'reporting' },
    },
    properties: { owner: 'user', retention: 'short' },
    location: 'file:///warehouse/views/sample',
  };
  const createdResponse = await route(
    ctx,
    'http://catalog.invalid/v1/namespaces/analytics/views',
    'POST',
    ['views'],
    { name: 'sample', ...definition },
  );
  assert.equal(createdResponse.status, 200);
  assert.deepEqual(created.identifier, id);
  assert.deepEqual(created.definition.properties, {
    owner: 'team',
    retention: 'short',
  });
  assert.deepEqual(created.definition.representations, [
    { type: 'sql', dialect: 'spark', sql: 'SELECT id' },
  ]);

  const registeredResponse = await registerView(
    ctx,
    request('http://catalog.invalid/v1/namespaces/analytics/register-view',
      'POST', { name: 'sample', 'metadata-location': metadataLocation }),
    namespace,
    { value: '' },
  );
  assert.equal(registeredResponse.status, 200);
  assert.deepEqual(registered, { identifier: id, location: metadataLocation });
  },
);

test(
  'validates view definitions, commit requirements, and commit updates',
  async () => {
  const base = metadata({ removeMe: 'yes' });
  let committed;
  let commitCount = 0;
  const catalog = {
    async loadView() {
      return responseView(base);
    },
    async commitViewMetadata(change) {
      committed = change;
      commitCount++;
      return responseView(change.metadata);
    },
  };
  const ctx = context(catalog);
  const url = 'http://catalog.invalid/v1/namespaces/analytics/views/sample';
  const requirements = [{ type: 'assert-view-uuid', uuid: viewUuid }];
  const secondSchema = {
    ...schema,
    fields: [
      ...schema.fields,
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  };
  const version = {
    'version-id': 2,
    'schema-id': -1,
    'timestamp-ms': 2n,
    summary: { change: 'schema' },
    representations: [{
      type: 'sql',
      dialect: 'spark',
      sql: 'SELECT id, label',
    }],
    'default-namespace': namespace,
  };
  const updated = await route(ctx, url, 'POST', ['views', 'sample'], {
    requirements,
    updates: [
      { action: 'assign-uuid', uuid: viewUuid },
      { action: 'upgrade-format-version', 'format-version': 1 },
      { action: 'add-schema', schema: secondSchema },
      { action: 'set-location', location: 'file:///warehouse/views/new' },
      { action: 'set-properties', updates: { owner: 'analytics' } },
      { action: 'remove-properties', removals: ['removeMe'] },
      { action: 'add-view-version', 'view-version': version },
      { action: 'set-current-view-version', 'view-version-id': -1 },
    ],
  });
  assert.equal(updated.status, 200);
  assert.deepEqual(committed.identifier, id);
  assert.equal(committed.expectedMetadataLocation, metadataLocation);
  assert.equal(committed.metadata['current-version-id'], 2);
  assert.equal(committed.metadata.versions[1]['schema-id'], 1);
  assert.deepEqual(committed.metadata.properties, { owner: 'analytics' });
  assert.equal(committed.metadata.location, 'file:///warehouse/views/new');

  const unchanged = await route(ctx, url, 'POST', ['views', 'sample'], {
    requirements,
    updates: [{ action: 'assign-uuid', uuid: viewUuid }],
  });
  assert.equal(unchanged.status, 200);
  assert.equal(commitCount, 1);
  assert.equal((await unchanged.json()).metadata['view-uuid'], viewUuid);

  for (const [input, code] of [
    [{ requirements: {}, updates: [] }, 'INVALID_ARGUMENT'],
    [{ requirements: [{ type: 'future' }], updates: [] },
      'UNSUPPORTED_FEATURE'],
    [{ requirements, updates: {} }, 'INVALID_ARGUMENT'],
    [{ requirements, updates: [{ action: 'future' }] },
      'UNSUPPORTED_FEATURE'],
    [{ requirements, updates: [{
      action: 'upgrade-format-version', 'format-version': 2,
    }] }, 'INVALID_ARGUMENT'],
    [{ requirements: [{ type: 'assert-view-uuid', uuid: 'different' }],
      updates: [] }, 'COMMIT_BASE_REPLACED'],
  ]) {
    await assert.rejects(
      route(ctx, url, 'POST', ['views', 'sample'], input),
      { icebergCode: code },
    );
  }
  },
);

test('drops views with hard deletion or configured soft deletion', async () => {
  let dropped = false;
  const hard = context({
    async dropView(identifier) {
      assert.deepEqual(identifier, id);
      dropped = true;
      return true;
    },
  });
  const url = 'http://catalog.invalid/v1/namespaces/analytics/views/sample';
  const result = await route(hard, url, 'DELETE', ['views', 'sample']);
  assert.equal(result.status, 204);
  assert.equal(dropped, true);

  let deletion;
  const soft = context({
    async loadView() {
      return responseView();
    },
    async softDeleteTabular(identifier, kind, expiresAt) {
      deletion = { identifier, kind, expiresAt };
      return true;
    },
  }, { softDelete: { retentionMs: 5000 } });
  const softResult = await route(soft, url, 'DELETE', ['views', 'sample']);
  assert.equal(softResult.status, 204);
  assert.deepEqual(deletion.identifier, id);
  assert.equal(deletion.kind, 'view');
  assert.ok(deletion.expiresAt > Date.now());

  const unsupported = context({}, { softDelete: { retentionMs: 5000 } });
  await assert.rejects(
    route(unsupported, url, 'DELETE', ['views', 'sample']),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  const missing = context({ async dropView() { return false; } });
  await assert.rejects(
    route(missing, url, 'DELETE', ['views', 'sample']),
    { icebergCode: 'CATALOG_NOT_FOUND' },
  );
});

test(
  'renames views and authorizes both ends when the namespace changes',
  async () => {
  const calls = [];
  let renamed;
  const ctx = context({
    async renameView(from, to) {
      renamed = { from, to };
    },
  }, {
    authorize: async (access) => {
      calls.push(access);
      return true;
    },
  });
  const result = await renameView(
    ctx,
    request('http://catalog.invalid/v1/views/rename', 'POST', {
      source: { namespace: ['analytics'], name: 'sample' },
      destination: { namespace: ['warehouse'], name: 'renamed' },
    }),
    { value: '' },
  );

  assert.equal(result.status, 204);
  assert.deepEqual(renamed, {
    from: id,
    to: { namespace: ['warehouse'], name: 'renamed' },
  });
  assert.deepEqual(calls.map(({ namespace: target }) => target), [
    ['analytics'],
    ['warehouse'],
  ]);
  },
);

test(
  'covers optional view definition values and unsupported routes',
  async () => {
  const definitions = [];
  const ctx = context({
    async loadNamespace() {},
    async createView(_identifier, definition) {
      definitions.push(definition);
      return responseView();
    },
  });
  const collectionUrl =
    'http://catalog.invalid/v1/namespaces/analytics/views';
  const definition = {
    schema,
    'view-version': {
      representations: [{ type: 'sql', dialect: 'spark', sql: 'SELECT id' }],
      'default-namespace': namespace,
    },
  };

  for (const defaultCatalog of ['analytics', null]) {
    const result = await route(
      ctx,
      collectionUrl,
      'POST',
      ['views'],
      { name: 'sample', ...definition, 'view-version': {
        ...definition['view-version'],
        'default-catalog': defaultCatalog,
      } },
    );
    assert.equal(result.status, 200);
  }
  assert.equal(definitions[0].defaultCatalog, 'analytics');
  assert.deepEqual(definitions[0].summary, {});
  assert.deepEqual(definitions[0].properties, {});
  assert.equal(definitions[1].defaultCatalog, null);

  for (const input of [
    { ...definition, 'view-version': {
      ...definition['view-version'], representations: 'sql',
    } },
    { ...definition, 'view-version': {
      ...definition['view-version'], 'default-catalog': 1,
    } },
  ]) {
    await assert.rejects(
      route(ctx, collectionUrl, 'POST', ['views'], {
        name: 'sample', ...input,
      }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  }

  const detailUrl = collectionUrl + '/sample';
  for (const [method, segments] of [
    ['PUT', ['views']],
    ['GET', ['views', 'sample', 'extra']],
    ['GET', ['views', '']],
    ['PATCH', ['views', 'sample']],
  ]) {
    await assert.rejects(
      route(ctx, detailUrl, method, segments),
      { icebergCode: 'CATALOG_NOT_FOUND' },
    );
  }

  let requestedPage;
  const paged = context({
    async listViewsPage(value, options) {
      requestedPage = { value, options };
      return { values: [id], nextPageToken: null };
    },
  });
  const pagedUrl = new URL(collectionUrl);
  pagedUrl.searchParams.set('pageToken', 'next');
  pagedUrl.searchParams.set('pageSize', '5');
  const page = await route(paged, pagedUrl.href, 'GET', ['views']);
  assert.deepEqual((await page.json()).identifiers, [
    { namespace, name: 'sample' },
  ]);
  assert.equal(requestedPage.options.pageToken, 'next');
  assert.equal(requestedPage.options.pageSize, 5);
  assert.ok(requestedPage.options.signal instanceof AbortSignal);
  assert.deepEqual(requestedPage.value, namespace);

  await assert.rejects(
    route(ctx, detailUrl, 'POST', ['views', 'sample'], {
      requirements: [],
      updates: [{
        action: 'set-current-view-version',
        'view-version-id': 'latest',
      }],
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});

test('covers soft view deletion expiry, races, and grant cleanup', async () => {
  const url =
    'http://catalog.invalid/v1/namespaces/analytics/views/sample';
  const softOptions = { softDelete: { retentionMs: 5000 } };
  const invalidExpiry = context({
    async loadView() {
      return responseView();
    },
    async softDeleteTabular() {
      return true;
    },
  }, { softDelete: { retentionMs: Number.MAX_SAFE_INTEGER } });
  await assert.rejects(
    route(invalidExpiry, url, 'DELETE', ['views', 'sample']),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const stale = context({
    async loadView() {
      return responseView();
    },
    async softDeleteTabular() {
      return false;
    },
  }, softOptions);
  await assert.rejects(
    route(stale, url, 'DELETE', ['views', 'sample']),
    { icebergCode: 'CATALOG_NOT_FOUND' },
  );

  const removed = [];
  const authorize = async () => true;
  authorize.removeResourceGrants = async (resource) => {
    removed.push(resource);
  };
  const hard = context({ async dropView() { return true; } }, { authorize });
  const soft = context({
    async loadView() {
      return responseView();
    },
    async softDeleteTabular() {
      return true;
    },
  }, { ...softOptions, authorize });

  assert.equal((await route(hard, url, 'DELETE', ['views', 'sample'])).status,
    204);
  assert.equal((await route(soft, url, 'DELETE', ['views', 'sample'])).status,
    204);
  assert.deepEqual(removed, [
    { type: 'view', identifier: id },
    { type: 'view', identifier: id },
  ]);
});

test('authorizes view renames by namespace and updates grants', async () => {
  const calls = [];
  const grants = [];
  const authorize = async (access) => {
    calls.push(access);
    return true;
  };
  authorize.renameResourceGrants = async (from, to) => {
    grants.push({ from, to });
  };
  const ctx = context({ async renameView() {} }, { authorize });
  const rename = (source, destination) => renameView(
    ctx,
    request('http://catalog.invalid/v1/views/rename', 'POST', {
      source,
      destination,
    }),
    { value: '' },
  );

  await rename(
    { namespace: ['analytics'], name: 'daily' },
    { namespace: ['warehouse'], name: 'daily' },
  );
  await rename(
    { namespace: ['analytics'], name: 'daily' },
    { namespace: ['analytics', 'monthly'], name: 'daily' },
  );
  await rename(
    { namespace: ['analytics'], name: 'daily' },
    { namespace: ['analytics'], name: 'daily' },
  );

  assert.equal(calls.length, 5);
  assert.equal(grants.length, 3);
});
