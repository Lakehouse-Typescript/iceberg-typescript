import assert from 'node:assert/strict';
import { test } from 'node:test';
import { gzipSync } from 'node:zlib';
import {
  RestCatalog,
  RestCatalogError,
  RestCommitUnknownError,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import {
  parseViewMetadata,
  viewSql,
  viewVersion,
} from '../../dist/entrypoints/catalog-metadata.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const identifier = { namespace: ['sales', 'New York'], name: 'count+daily' };
const uuid = '11111111-2222-4333-8444-aabbeeffeedd';
const stamp = 9_223_372_036_854_775_002n;
const representation = (sql, dialect = 'spark') => ({
  type: 'sql',
  sql,
  dialect,
});
const version = (id, time, sql) => ({
  'version-id': id,
  'schema-id': 0,
  'timestamp-ms': time,
  summary: {},
  representations: [representation(sql)],
  'default-namespace': ['db'],
});
const metadata = () => ({
  'view-uuid': uuid,
  'format-version': 1,
  location: 'file:///warehouse/view',
  schemas: [schema],
  'current-version-id': 2,
  versions: [version(1, stamp, 'SELECT 1'), version(2, stamp + 1n, 'SELECT 2')],
  'version-log': [
    { 'timestamp-ms': stamp, 'version-id': 1 },
    { 'timestamp-ms': stamp + 1n, 'version-id': 2 },
  ],
});

test(
  'view metadata preserves exact history timestamps, unknown representations, and rollback selection',
  () => {
    const input = metadata();
    const unknown = {
      type: 'future-plan',
      value: { engine: 'test', id: stamp + 2n },
    };
    input.versions[0].representations.push(unknown);
    input['version-log'].push({ 'timestamp-ms': stamp + 2n, 'version-id': 1 });
    input['current-version-id'] = 1;
    const json = stringifyIcebergJson(input);
    const parsed = parseViewMetadata(gzipSync(json));
    assert.deepEqual(parsed, input);
    assert.equal(viewVersion(parsed)['version-id'], 1);
    assert.equal(viewVersion(parsed, { asOf: stamp + 1n })['version-id'], 2);
    assert.equal(
      viewSql(parsed, 'Spark', { asOf: stamp + 2n }).sql,
      'SELECT 1',
    );
    assert.equal(viewSql(parsed, 'spark', { versionId: 2 }).sql, 'SELECT 2');
    assert.throws(() => viewSql(parsed, 'trino'), /has no trino SQL/);
    assert.throws(
      () => viewVersion(parsed, { asOf: stamp - 1n }),
      /No retained view version/,
    );
    assert.throws(
      () => viewVersion(parsed, { asOf: stamp, versionId: 2 }),
      /Choose either/,
    );
    input.versions[0].representations.push(representation('SELECT 7', 'SPARK'));
    assert.throws(
      () => parseViewMetadata(stringifyIcebergJson(input)),
      /Duplicate view SQL dialect/,
    );
    input.versions[0].representations.pop();
    input.versions[0]['schema-id'] = 6;
    assert.throws(
      () => parseViewMetadata(stringifyIcebergJson(input)),
      /Missing schema for view version 1/,
    );
  },
);

test('reads views whose history includes an expired version', () => {
  const input = metadata();
  input.versions.shift();
  const read = () => parseViewMetadata(stringifyIcebergJson(input));
  const parsed = read();
  assert.deepEqual(parsed['version-log'], input['version-log']);
  assert.equal(viewSql(parsed, 'spark').sql, 'SELECT 2');
  assert.throws(
    () => viewVersion(parsed, { asOf: stamp }),
    /version 1 selected by timestamp is no longer retained/,
  );
  input['current-version-id'] = 1;
  assert.throws(read, /Missing current view version 1/);
});

test(
  'defaults an embedded view schema ID to zero and still validates schema references',
  () => {
    const input = metadata();
    input.schemas = [{ type: 'struct', fields: schema.fields }];
    const read = () => parseViewMetadata(stringifyIcebergJson(input));
    assert.deepEqual(read().schemas, [schema]);
    input.schemas.push(schema);
    assert.throws(read, /duplicate view schema ID 0/);
    input.schemas.pop();
    delete input.versions[0]['schema-id'];
    assert.throws(read, /Expected safe integer for view schema ID/);
  },
);

test(
  'REST views use paginated catalog paths, scoped commits, and exact version sentinels',
  async () => {
    const listPath =
      '/catalog/v1/team%20space/namespaces/sales%1FNew%20York/views';
    const viewPath = listPath + '/count%2Bdaily';
    const changeSchema = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'region', type: 'string', required: false },
      ],
    };
    const raw = metadata();
    raw.schemas = [{ type: 'struct', fields: schema.fields }];
    raw.properties = { place: 'user', label: 'server' };
    const labels = {
      'object-labels': { product: 'sales' },
      fields: [{ 'field-id': 1, labels: { dataType: 'identifier' } }],
    };
    const envelope = {
      'metadata-location': raw.location + '/metadata/current.metadata.json',
      metadata: raw,
      config: { token: 'view-token' },
      labels,
    };
    const response = (body, status = 200) =>
      new Response(stringifyIcebergJson(body), {
        status,
        headers: { etag: '"current"' },
      });
    const calls = [];
    let commitFailure;
    let loseResponse = false;
    const catalog = await RestCatalog.connect(
      'https://catalog.invalid/catalog',
      {
        token: 'catalog-token',
        async fetch(url, options) {
          calls.push({
            path: url.pathname,
            method: options.method,
            headers: options.headers,
            query: url.searchParams,
            body: options.body,
          });
          if (url.pathname === '/catalog/v1/config') {
            return response({
              defaults: { 'view-default.place': 'default' },
              overrides: {
                prefix: 'team space',
                'view-override.label': 'server',
              },
              'idempotency-key-lifetime': 'PT30M',
            });
          }
          if (url.pathname === listPath && options.method === 'GET') {
            return response(
              url.searchParams.get('pageToken') === '+ / next'
                ? { identifiers: [{ ...identifier, name: 'second' }] }
                : { identifiers: [identifier], 'next-page-token': '+ / next' },
            );
          }
          if (url.pathname === listPath && options.method === 'POST') {
            return response(envelope);
          }
          assert.equal(url.pathname, viewPath);
          if (options.method === 'GET') {
            return response(envelope);
          }
          assert.equal(options.method, 'POST');
          if (commitFailure === 200) {
            return new Response('{malformed');
          }
          if (commitFailure) {
            return response(
              { error: { type: 'CommitFailedException', message: 'conflict' } },
              commitFailure,
            );
          }
          const { updates } = parseIcebergJson(options.body);
          for (const update of updates) {
            if (update.action === 'add-schema') {
              raw.schemas.push({ ...update.schema, 'schema-id': 1 });
            }
            if (update.action === 'add-view-version') {
              raw.versions.push({ ...update['view-version'], 'schema-id': 1 });
            }
            if (update.action === 'set-current-view-version') {
              const id =
                update['view-version-id'] < 0
                  ? raw.versions.at(-1)['version-id']
                  : update['view-version-id'];
              raw['current-version-id'] = id;
              raw['version-log'].push({
                'timestamp-ms': stamp + 1n,
                'version-id': id,
              });
            }
          }
          if (loseResponse) {
            throw new Error('response lost');
          }
          return response(envelope);
        },
      },
    );
    assert.deepEqual(
      await Array.fromAsync(catalog.listViews(identifier.namespace, 1)),
      [identifier, { ...identifier, name: 'second' }],
    );
    assert.equal(calls[1].query.get('pageToken'), '');
    assert.equal(calls.at(-1).query.get('pageToken'), '+ / next');
    assert.equal(await catalog.viewExists(identifier), true);
    assert.equal(calls.at(-1).method, 'GET');
    const created = await catalog.createView(identifier, {
      schema,
      representations: [representation('SELECT 1')],
      properties: { place: 'user', label: 'requested' },
    });
    assert.equal(created.metadata['view-uuid'], uuid);
    assert.equal(created.etag, '"current"');
    const sent = parseIcebergJson(calls.at(-1).body);
    assert.deepEqual(sent.properties, { place: 'user', label: 'server' });
    assert.deepEqual(
      sent['view-version']['default-namespace'],
      identifier.namespace,
    );

    const unchanged = {
      schema,
      properties: { place: 'user' },
      representations: [representation('SELECT 2')],
    };
    const count = calls.length;
    await catalog.replaceView(identifier, unchanged);
    assert.equal(calls.length, count + 1);
    await catalog.replaceView(identifier, {
      ...unchanged,
      representations: [representation('SELECT 1')],
    });
    assert.deepEqual(parseIcebergJson(calls.at(-1).body).updates, [
      { action: 'set-current-view-version', 'view-version-id': 1 },
    ]);
    await catalog.replaceView(identifier, {
      ...unchanged,
      schema: changeSchema,
      defaultCatalog: 'default',
      representations: [representation('SELECT 3')],
    });
    const request = calls.at(-1);
    const commit = parseIcebergJson(request.body);
    assert.equal(request.headers.get('authorization'), 'Bearer view-token');
    assert.match(request.headers.get('idempotency-key'), /^[a-f\d-]{36}$/);
    assert.deepEqual(commit.requirements, [{ type: 'assert-view-uuid', uuid }]);
    assert.deepEqual(
      commit.updates.map((update) => update.action),
      ['add-schema', 'add-view-version', 'set-current-view-version'],
    );
    assert.equal(commit.updates[1]['view-version']['timestamp-ms'], stamp + 1n);
    assert.equal(commit.updates[1]['view-version']['schema-id'], -1);
    assert.equal(commit.updates[2]['view-version-id'], -1);
    const loaded = await catalog.loadView(identifier, {
      expectedUuid: uuid.toUpperCase(),
    });
    assert.equal(loaded.metadata['view-uuid'], uuid);
    assert.deepEqual(loaded.labels, labels);
    await assert.rejects(
      catalog.loadView(identifier, { expectedUuid: 'different' }),
      /View UUID changed/,
    );

    commitFailure = 409;
    const prior = calls.length;
    await assert.rejects(
      catalog.rollbackView(identifier, 1),
      (error) => error instanceof RestCatalogError && error.status === 409,
    );
    assert.equal(calls.length, prior + 2);
    commitFailure = 200;
    await assert.rejects(
      catalog.rollbackView(identifier, 1),
      RestCommitUnknownError,
    );
    commitFailure = undefined;
    loseResponse = true;
    assert.equal(
      (await catalog.rollbackView(identifier, 1)).metadata[
        'current-version-id'
      ],
      1,
    );
    assert.equal(calls.at(-1).method, 'GET');
  },
);
