import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { createIcebergRestHandler } from '../../../dist/entrypoints/server.js';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';

const configRequest = () =>
  new Request('http://catalog.invalid/v1/config');

test('REST authorization denies missing and non-affirmative decisions', async () => {
  const catalog = { warehouse: '/tmp/iceberg-rest-security' };
  const denied = await createIcebergRestHandler(catalog)(configRequest());
  assert.equal(denied.status, 403);

  const undefinedDecision = await createIcebergRestHandler(catalog, {
    authorize: () => undefined,
  })(configRequest());
  assert.equal(undefinedDecision.status, 403);

  const explicitlyPublic = await createIcebergRestHandler(catalog, {
    allowUnauthenticated: true,
  })(configRequest());
  assert.equal(explicitlyPublic.status, 200);

  const explicitlyAllowed = await createIcebergRestHandler(catalog, {
    authorize: () => true,
  })(configRequest());
  assert.equal(explicitlyAllowed.status, 200);
});

test('REST create, stage, and location commits reject unsafe table paths',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-locations-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const warehouse = join(root, 'warehouse');
    const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
      warehouse,
    });
    t.after(() => catalog.close());
    await catalog.createNamespace(['events']);
    const handler = createIcebergRestHandler(catalog, {
      authorize: () => true,
    });
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    const create = (name, options = {}) => handler(new Request(
      'http://catalog.invalid/v1/namespaces/events/tables',
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ name, schema, ...options }),
      },
    ));
    const ownerId = { namespace: ['events'], name: 'owner' };
    const created = await create('owner');
    assert.equal(created.status, 200);
    const owner = await catalog.loadTable(ownerId);

    assert.equal((await create('outside', {
      location: join(root, 'outside'),
    })).status, 400);
    assert.equal((await create('staged-outside', {
      location: join(root, 'staged-outside'),
      'stage-create': true,
    })).status, 400);
    assert.equal((await create('shared-data', {
      properties: { 'write.data.path': owner.metadata.location },
    })).status, 400);
    assert.equal((await create('nested', {
      location: join(owner.metadata.location, 'nested'),
    })).status, 400);

    const moved = await handler(new Request(
      'http://catalog.invalid/v1/namespaces/events/tables/owner',
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          requirements: [
            { type: 'assert-table-uuid', uuid: owner.metadata['table-uuid'] },
          ],
          updates: [{
            action: 'set-location',
            location: join(root, 'moved-outside'),
          }],
        }),
      },
    ));
    assert.equal(moved.status, 400);
    assert.equal((await catalog.loadTable(ownerId)).metadata.location,
      owner.metadata.location);
    assert.equal(await catalog.tableOrViewExists({
      namespace: ['events'], name: 'staged-outside',
    }), false);
  },
);

test('REST malformed metadata errors do not include file contents', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-metadata-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse,
  });
  t.after(() => catalog.close());
  catalog.createNamespace(['events']);
  await mkdir(warehouse, { recursive: true });
  const contents = 'SENSITIVE-REST-MARKER { invalid JSON';
  const path = join(warehouse, 'malformed.metadata.json');
  await writeFile(path, contents);
  const handler = createIcebergRestHandler(catalog, { authorize: () => true });
  const response = await handler(new Request(
    'http://catalog.invalid/v1/namespaces/events/register',
    {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        name: 'malformed',
        'metadata-location': pathToFileURL(path).href,
      }),
    },
  ));
  const error = await response.json();
  assert.equal(response.status, 400);
  assert.equal(error.error.message, 'Malformed table metadata');
  assert.equal(JSON.stringify(error).includes(contents), false);
  assert.equal(JSON.stringify(error).includes('SENSITIVE-REST-MARKER'), false);
});
