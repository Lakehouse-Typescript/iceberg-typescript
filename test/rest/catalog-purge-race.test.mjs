import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { RestCatalog } from '../../dist/entrypoints/rest.js';
import { createIcebergRestHandler } from '../../dist/entrypoints/server.js';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

async function filesIn(directory) {
  const entries = await readdir(directory, { withFileTypes: true }).catch(
    (error) => {
      if (error.code === 'ENOENT') {
        return [];
      }
      throw error;
    },
  );
  const files = [];
  for (const entry of entries) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) {
      files.push(...(await filesIn(path)));
    } else {
      files.push(path);
    }
  }
  return files;
}

test('purging during a REST append reports a missing table and cleans staged files', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-purge-race-'));
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse,
  });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  const id = { namespace: ['events'], name: 'records' };
  await catalog.createNamespace(id.namespace);
  const table = await catalog.createTable(id, schema);
  await table.append([{ id: 1 }]);
  const handler = createIcebergRestHandler(catalog, { authorize: () => true });
  let purged = false;
  const rest = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, options) {
      if (
        !purged &&
        options.method === 'POST' &&
        url.pathname.endsWith('/records')
      ) {
        purged = true;
        await catalog.dropTable(id, { purge: true });
      }
      return handler(new Request(url, options));
    },
  });
  const loaded = await rest.loadTable(id);
  await assert.rejects(loaded.append([{ id: 2 }]), {
    icebergCode: 'CATALOG_NOT_FOUND',
  });
  assert.equal(purged, true);
  assert.deepEqual(await filesIn(join(warehouse, 'events', 'records')), []);
});

test('REST reports invalid registration paths and stale table handles', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-errors-'));
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse,
  });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  const id = { namespace: ['events'], name: 'records' };
  await catalog.createNamespace(id.namespace);
  await catalog.createTable(id, schema);
  const handler = createIcebergRestHandler(catalog, { authorize: () => true });
  const post = (path, body) =>
    handler(
      new Request('http://catalog.invalid/v1' + path, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(body),
      }),
    );
  const directory = await post('/namespaces/events/register', {
    name: 'other',
    'metadata-location': pathToFileURL(join(warehouse, 'events')).href,
  });
  assert.equal(directory.status, 400);
  const unicode = await post('/namespaces/events/tables', {
    name: '\ud800',
    schema,
  });
  assert.equal(unicode.status, 400);
  const rest = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    fetch: (url, options) => handler(new Request(url, options)),
  });
  const stale = await rest.loadTable(id);
  await catalog.renameTable(id, { ...id, name: 'renamed' });
  await assert.rejects(stale.append([{ id: 1 }]), {
    icebergCode: 'COMMIT_BASE_REPLACED',
  });
});
