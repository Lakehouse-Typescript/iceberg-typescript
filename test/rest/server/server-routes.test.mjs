import assert from 'node:assert/strict';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { alwaysTrue } from '../../../dist/entrypoints/expressions.js';
import { RestCatalog } from '../../../dist/entrypoints/rest.js';
import { createIcebergRestHandler } from '../../../dist/entrypoints/server.js';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function request(path, method = 'GET', body) {
  return new Request('http://catalog.invalid/v1' + path, {
    method,
    ...(body !== undefined && {
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    }),
  });
}

async function createScanCatalog(t, formatVersion) {
  const warehouse = await mkdtemp(join(tmpdir(), 'iceberg-rest-v4-'));
  const sqlite = await SQLiteCatalog.open(':memory:', { warehouse });
  t.after(async () => {
    sqlite.close();
    await rm(warehouse, { recursive: true, force: true });
  });
  const id = { namespace: ['sales'], name: 'events' };
  await sqlite.createNamespace(id.namespace);
  const table = await sqlite.createTable(id, schema, { formatVersion });
  const handler = createIcebergRestHandler(sqlite, {
    authorize: () => true,
    loadTableEnrichment: () => ({
      config: { 'scan-planning-v4-column-files': 'true' },
    }),
  });
  const rest = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    fetch: (url, options) => handler(new Request(url, options)),
  });
  return { table, rest, id, options: { planning: 'server' } };
}

test('v4 server scans return plain files and shared deletion vectors', async (t) => {
  const { table, rest, id, options } = await createScanCatalog(t, 4);
  const rows = [1n, 2n, 3n, 4n].map((id) => ({ id }));
  const written = await table.append(rows, { maxRowsPerFile: 2 });
  assert.deepEqual(await Array.fromAsync(rest.scan(id, options)), rows);

  const files = await written.planFiles();
  await written.deletePositions(
    files.map(({ file }) => ({ path: file.path, position: 0n })),
  );
  const { tasks } = await rest.planTableScan(id, options);
  assert.equal(tasks.length, 2);
  const [first, second] = tasks.map((task) => task.deletes[0].file);
  assert.equal(first.path, second.path);
  assert.notEqual(first.contentOffset, second.contentOffset);
  const { size } = await stat(new URL(first.path), { bigint: true });
  assert.equal(first.fileSize, size);
  assert.equal(second.fileSize, size);
  assert.deepEqual(
    await Array.fromAsync(rest.scan(id, options)), [{ id: 2n }, { id: 4n }],
  );
});

test('v4 server plans resolve retained v2 delete paths after upgrade', async (t) => {
  const { table, rest, id, options } = await createScanCatalog(t, 2);
  const rows = [1n, 2n, 3n, 4n].map((id) => ({ id }));
  const written = await table.append(rows, { maxRowsPerFile: 2 });
  const [{ file }] = await written.planFiles();
  const positioned = await written.deletePositions([
    { path: file.path, position: 0n },
  ]);
  const deleted = await positioned.deleteEqual(['id'], [{ id: 3n }]);
  const upgraded = await (await deleted.upgrade(4)).append([{ id: 5n }]);
  const { tasks } = await rest.planTableScan(id, options);
  const paths = (tasks) => tasks.flatMap((task) => task.deletes.map(
    ({ file }) => [file.path, file.referencedDataFile ?? null],
  ));
  assert.deepEqual(paths(tasks), paths(await upgraded.planFiles()));
  assert.deepEqual(await Array.fromAsync(rest.scan(id, options)), [
    { id: 2n }, { id: 4n }, { id: 5n },
  ]);
});

test('updates metadata through SQLite and REST table handles', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-table-edits-'));
  const sqlite = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(async () => {
    sqlite.close();
    await rm(root, { recursive: true, force: true });
  });
  const handler = createIcebergRestHandler(sqlite, { authorize: () => true });
  const rest = await RestCatalog.connect('http://catalog.invalid', {
    fetch: (url, options) => handler(new Request(url, options)),
  });
  const namespace = ['edits'];
  await sqlite.createNamespace(namespace);

  for (const [name, catalog] of [['local', sqlite], ['remote', rest]]) {
    const id = { namespace, name };
    await sqlite.createTable(id, schema, { properties: { owner: 'old' } });
    const table = await catalog.loadTable(id);
    const signal = new AbortController().signal;
    const schemaTable = await table.updateSchema(
      (edit) => edit.addColumn('label', 'string'), { signal },
    );
    const propsTable = await schemaTable.updateProperties(
      { state: 'ready' }, ['owner'], { signal },
    );
    const fields = [{ 'source-id': 1, name: 'by_id', transform: 'identity' }];
    const specTable = await propsTable.updatePartitionSpec(fields, {
      expectedSpecId: table.spec()['spec-id'],
      signal,
    });
    assert.notEqual(table, schemaTable);
    assert.deepEqual(table.schema.fields.map(({ name }) => name), ['id']);
    assert.equal(table.properties().owner, 'old');
    assert.equal(propsTable.spec().fields.length, 0);
    assert.deepEqual(specTable.schema.fields.map(({ name }) => name), [
      'id', 'label',
    ]);
    assert.equal(specTable.properties().state, 'ready');
    assert.equal(specTable.properties().owner, undefined);
    assert.equal(specTable.spec().fields[0].name, 'by_id');
    assert.equal((await sqlite.loadTable(id)).metadataLocation,
      specTable.metadataLocation);
    await assert.rejects(specTable.updatePartitionSpec(fields, {
      expectedSpecId: table.spec()['spec-id'],
    }), { icebergCode: 'COMMIT_CONFLICT' });
    const reason = new Error('cancel metadata edit');
    await assert.rejects(specTable.updateProperties({}, [], {
      signal: AbortSignal.abort(reason),
    }), (error) => error === reason);
  }
});

test('REST table writes reject a replacement before writing and on retry',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-stale-write-'));
    const warehouse = join(root, 'warehouse');
    const sqlite = await SQLiteCatalog.open(':memory:', { warehouse });
    t.after(async () => {
      sqlite.close();
      await rm(root, { recursive: true, force: true });
    });
    const id = { namespace: ['test'], name: 'events' };
    const archived = { ...id, name: 'archived_events' };
    await sqlite.createNamespace(id.namespace);
    const original = await sqlite.createTable(id, schema, {
      properties: {
        'commit.retry.min-wait-ms': '0',
        'commit.retry.max-wait-ms': '0',
      },
    });
    let commits = 0;
    const handler = createIcebergRestHandler(sqlite, { authorize: () => true });
    const catalog = await RestCatalog.connect('http://127.0.0.1', {
      allowLocalFileIO: true,
      async fetch(url, options) {
        if (options.method === 'POST' && url.pathname.endsWith('/events')) {
          assert.equal(++commits, 1);
          const commit = JSON.parse(options.body);
          assert.ok(commit.requirements.some(({ type, uuid }) =>
            type === 'assert-table-uuid' && uuid === original.uuid()));
          await sqlite.renameTable(id, archived);
          await sqlite.createTable(id, schema, {
            location: join(warehouse, 'test', 'replacement'),
          });
        }
        return handler(new Request(url, options));
      },
    });

    const stale = await catalog.loadTable(id);
    const replaced = { icebergCode: 'COMMIT_BASE_REPLACED' };
    await assert.rejects(stale.append([{ id: 1n }], { retries: 1 }), replaced);

    const where = alwaysTrue();
    const writes = {
      append: () => stale.append([{ id: 2n }]),
      appendFiles: () => stale.appendFiles([]),
      appendManifests: () => stale.appendManifests([]),
      replacePartitions: () => stale.replacePartitions([]),
      overwriteFiles: () => stale.overwriteFiles(where, []),
      deleteWhere: () => stale.deleteWhere(where),
      updateWhere: () => stale.updateWhere(where, { id: 2n }),
      deletePositions: () => stale.deletePositions([]),
      deleteEqual: () => stale.deleteEqual(['id'], []),
      rowDelta: () => stale.rowDelta({}),
      rewriteFiles: () => stale.rewriteFiles({}),
      mergeInto: () => stale.mergeInto([], { keys: ['id'] }),
      removeFiles: () => stale.removeFiles([]),
      removeDanglingDeletes: () => stale.removeDanglingDeletes(),
    };
    for (const [method, write] of Object.entries(writes)) {
      await assert.rejects(write, replaced, method);
    }
    assert.equal(commits, 1);
    for (const identifier of [id, archived]) {
      const table = await sqlite.loadTable(identifier);
      assert.deepEqual(await Array.fromAsync(table.scan()), []);
    }
  });

test('serves namespace, table, staged-create, and function routes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-routes-'));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  const handler = createIcebergRestHandler(catalog, {
    authorize: () => true,
    issueOAuthToken: async (context) => {
      assert.equal(context.clientId, 'client');
      assert.equal(context.clientSecret, 'secret');
      assert.equal(context.scope, 'read write');
      return { accessToken: 'issued', expiresIn: 60, scope: context.scope };
    },
  });

  const config = await handler(request('/config'));
  assert.equal(config.status, 200);
  const configBody = await config.json();
  assert.ok(configBody.defaults);
  assert.ok(configBody.endpoints.includes('GET /v1/{prefix}/namespaces'));
  assert.ok(!configBody.endpoints.includes('POST /v1/sql'));
  assert.equal((await handler(request('/sql', 'POST', {
    sql: 'SELECT 1',
  }))).status, 404);

  const createdNamespace = await handler(request('/namespaces', 'POST', {
    namespace: ['events'],
    properties: { owner: 'analytics' },
  }));
  assert.equal(createdNamespace.status, 200);
  assert.deepEqual((await createdNamespace.json()).namespace, ['events']);
  const namespaceList = await handler(request('/namespaces'));
  assert.deepEqual((await namespaceList.json()).namespaces, [['events']]);
  const namespace = await handler(request('/namespaces/events'));
  assert.deepEqual((await namespace.json()).properties, {
    location: new URL('file://' + join(root, 'warehouse', 'events')).href,
    owner: 'analytics',
  });
  assert.equal((await handler(request('/namespaces/events', 'HEAD'))).status,
    204);

  const updatedNamespace = await handler(request(
    '/namespaces/events/properties', 'POST', {
      updates: { team: 'warehouse' },
      removals: ['owner'],
    },
  ));
  assert.equal(updatedNamespace.status, 200);
  const namespaceChanges = await updatedNamespace.json();
  assert.deepEqual(namespaceChanges.updated, ['team']);
  assert.deepEqual(namespaceChanges.removed, ['owner']);

  const createdTable = await handler(request('/namespaces/events/tables',
    'POST', { name: 'records', schema }));
  assert.equal(createdTable.status, 200);
  const tableBody = await createdTable.json();
  const identifier = { namespace: ['events'], name: 'records' };
  const tableList = await handler(request('/namespaces/events/tables'));
  assert.deepEqual((await tableList.json()).identifiers, [identifier]);
  const loaded = await handler(request('/namespaces/events/tables/records'));
  assert.equal((await loaded.json()).metadata['table-uuid'],
    tableBody.metadata['table-uuid']);
  assert.equal((await handler(request(
    '/namespaces/events/tables/records', 'HEAD',
  ))).status, 204);

  const committed = await handler(request(
    '/namespaces/events/tables/records', 'POST', {
      requirements: [{
        type: 'assert-table-uuid',
        uuid: tableBody.metadata['table-uuid'],
      }],
      updates: [{
        action: 'set-properties',
        updates: { owner: 'rest' },
      }],
    },
  ));
  assert.equal(committed.status, 200);
  const committedBody = await committed.json();
  assert.equal(committedBody.metadata.properties.owner, 'rest');

  const transaction = await handler(request('/transactions/commit', 'POST', {
    'table-changes': [{
      identifier,
      requirements: [{
        type: 'assert-table-uuid',
        uuid: tableBody.metadata['table-uuid'],
      }],
      updates: [{
        action: 'set-properties',
        updates: { transaction: 'committed' },
      }],
    }],
  }));
  assert.equal(transaction.status, 204);
  const afterTransaction = await handler(request(
    '/namespaces/events/tables/records',
  ));
  assert.equal((await afterTransaction.json()).metadata.properties.transaction,
    'committed');

  const renamed = await handler(request('/tables/rename', 'POST', {
    source: identifier,
    destination: { namespace: ['events'], name: 'renamed' },
  }));
  assert.equal(renamed.status, 204);
  assert.equal((await handler(request(
    '/namespaces/events/tables/renamed', 'GET',
  ))).status, 200);

  const unregistered = await handler(request(
    '/namespaces/events/tables/renamed/unregister', 'POST',
  ));
  assert.equal(unregistered.status, 200);
  const unregisteredBody = await unregistered.json();
  const registered = await handler(request('/namespaces/events/register',
    'POST', {
      name: 'registered',
      'metadata-location': unregisteredBody['metadata-location'],
    }));
  assert.equal(registered.status, 200);
  assert.equal((await handler(request(
    '/namespaces/events/tables/registered?purgeRequested=invalid', 'DELETE',
  ))).status, 400);
  assert.equal((await handler(request(
    '/namespaces/events/tables/registered?purgeRequested=true', 'DELETE',
  ))).status, 204);

  const staged = await handler(request('/namespaces/events/tables', 'POST', {
    name: 'staged',
    schema,
    'stage-create': true,
  }));
  assert.equal(staged.status, 200);
  assert.ok((await staged.json()).metadata.location);

  const functions = await handler(request('/namespaces/events/functions'));
  assert.equal(functions.status, 200);
  assert.deepEqual((await functions.json()).identifiers, []);

  const invalidParent = await handler(request('/namespaces?parent=events%1F'));
  assert.equal(invalidParent.status, 400);
  const unknownTableAction = await handler(request(
    '/namespaces/events/tables/renamed/oops',
  ));
  assert.equal(unknownTableAction.status, 404);
  assert.equal((await handler(request('/namespaces/events', 'PUT'))).status,
    404);

  const tokenResponse = await handler(new Request(
    'http://catalog.invalid/v1/oauth/tokens',
    {
      method: 'POST',
      headers: {
        authorization: 'Basic ' +
          Buffer.from('client:secret').toString('base64'),
        'content-type': 'application/x-www-form-urlencoded',
      },
      body: 'grant_type=client_credentials&scope=read+write',
    },
  ));
  assert.equal(tokenResponse.status, 200);
  assert.deepEqual(await tokenResponse.json(), {
    access_token: 'issued',
    token_type: 'bearer',
    expires_in: 60,
    scope: 'read write',
  });
});

test('serves view registration, reads, commits, and deletion routes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-views-'));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  catalog.createNamespace(['analytics']);
  const handler = createIcebergRestHandler(catalog, { authorize: () => true });
  const viewDefinition = {
    name: 'summary',
    schema,
    'view-version': {
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT id FROM events',
      }],
      'default-namespace': ['analytics'],
      summary: {},
    },
  };
  const created = await handler(request(
    '/namespaces/analytics/views', 'POST', viewDefinition,
  ));
  assert.equal(created.status, 200);
  const createdBody = await created.json();
  const list = await handler(request('/namespaces/analytics/views'));
  assert.deepEqual((await list.json()).identifiers, [{
    namespace: ['analytics'],
    name: 'summary',
  }]);
  const detailPath = '/namespaces/analytics/views/summary';
  assert.equal((await handler(request(detailPath, 'GET'))).status, 200);
  assert.equal((await handler(request(detailPath, 'HEAD'))).status, 204);

  const committed = await handler(request(detailPath, 'POST', {
    requirements: [{
      type: 'assert-view-uuid',
      uuid: createdBody.metadata['view-uuid'],
    }],
    updates: [{
      action: 'set-properties',
      updates: { owner: 'analytics' },
    }],
  }));
  assert.equal(committed.status, 200);
  assert.equal((await committed.json()).metadata.properties.owner,
    'analytics');

  const registered = await handler(request(
    '/namespaces/analytics/register-view', 'POST', {
      name: 'registered',
      'metadata-location': createdBody['metadata-location'],
    }));
  assert.equal(registered.status, 200);
  assert.equal((await registered.json()).metadata['view-uuid'],
    createdBody.metadata['view-uuid']);
  assert.equal((await handler(request(detailPath, 'DELETE'))).status, 204);
});

test('REST accepts Java create defaults for immediate and staged tables',
  async (t) => {
    const warehouse = await mkdtemp(join(tmpdir(), 'iceberg-defaults-'));
    const catalog = await SQLiteCatalog.open(':memory:', { warehouse });
    t.after(async () => {
      catalog.close();
      await rm(warehouse, { recursive: true, force: true });
    });
    await catalog.createNamespace(['events']);
    const handler = createIcebergRestHandler(catalog, {
      authorize: () => true,
    });
    for (const staged of [false, true]) {
      const result = await handler(request('/namespaces/events/tables',
        'POST', {
          name: staged ? 'staged' : 'created',
          schema,
          location: null,
          'partition-spec': null,
          'write-order': null,
          properties: staged ? null : {},
          'stage-create': staged,
        }));
      assert.equal(result.status, 200);
      const { metadata } = await result.json();
      assert.ok(metadata.location);
      assert.deepEqual(metadata['partition-specs'][0].fields, []);
      assert.deepEqual(metadata['sort-orders'][0].fields, []);
    }
  });

test('REST commit responses are independent of load-time hooks', async (t) => {
  const warehouse = await mkdtemp(join(tmpdir(), 'iceberg-commit-response-'));
  const catalog = await SQLiteCatalog.open(':memory:', { warehouse });
  t.after(async () => {
    catalog.close();
    await rm(warehouse, { recursive: true, force: true });
  });
  const id = { namespace: ['events'], name: 'records' };
  await catalog.createNamespace(id.namespace);
  let calls = 0;
  const fail = () => {
    calls++;
    throw new Error('load service unavailable');
  };
  const handler = createIcebergRestHandler(catalog, {
    authorize: () => true,
    loadTableEnrichment: fail,
    loadStorageCredentials: fail,
  });
  const path = '/namespaces/events/tables/records';
  const staged = await catalog.prepareTableMetadata(id, schema, {
    formatVersion: 2, stageCreate: true,
  });
  await catalog.reserveTableLocation(id, staged);
  const create = [
    { action: 'upgrade-format-version', 'format-version': 2 },
    { action: 'assign-uuid', uuid: staged['table-uuid'] },
    { action: 'set-location', location: staged.location },
    { action: 'add-schema', schema },
    { action: 'set-current-schema', 'schema-id': -1 },
    { action: 'add-spec', spec: { 'spec-id': 0, fields: [] } },
    { action: 'set-default-spec', 'spec-id': -1 },
    {
      action: 'add-sort-order',
      'sort-order': { 'order-id': 0, fields: [] },
    },
    { action: 'set-default-sort-order', 'sort-order-id': -1 },
  ];
  for (const creating of [true, false]) {
    const post = request(path, 'POST', {
      requirements: creating ? [{ type: 'assert-create' }] : [],
      updates: creating ? create : [{
        action: 'set-properties', updates: { owner: 'new' },
      }],
    });
    post.headers.set('X-Iceberg-Access-Delegation', 'vended-credentials');
    const result = await handler(post);
    const body = await result.json();
    assert.equal(result.status, 200, JSON.stringify(body.error));
    assert.deepEqual(Object.keys(body).sort(), [
      'metadata', 'metadata-location',
    ]);
    const table = await catalog.loadTable(id);
    assert.equal(body['metadata-location'], table.metadataLocation);
    assert.equal(body.metadata.properties.owner, creating ? undefined : 'new');
  }
  assert.equal(calls, 0);
  assert.equal((await handler(request(path))).status, 500);
  assert.equal(calls, 1);

  // A missing table during the post-commit reload is an uncertain outcome.
  const { catalogError } = await import('../../../dist/catalog/errors.js');
  let published = false;
  const lostResponse = createIcebergRestHandler({
    async commitTableMetadataTransaction() { published = true; },
    async loadTable() {
      throw catalogError('CATALOG_NOT_FOUND', 'Missing after commit');
    },
  }, { authorize: () => true });
  const result = await lostResponse(request(path, 'POST', {
    requirements: [{ type: 'assert-create' }], updates: create,
  }));
  assert.equal(published, true);
  assert.equal(result.status, 500);
});
