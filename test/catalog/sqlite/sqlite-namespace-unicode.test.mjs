import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';

test('pages children of namespaces containing supplementary characters', async (t) => {
  const warehouse = await mkdtemp(join(tmpdir(), 'iceberg-namespace-unicode-'));
  t.after(() => rm(warehouse, { recursive: true, force: true }));
  const catalog = await SQLiteCatalog.open(':memory:', {
    warehouse,
  });
  t.after(() => catalog.close());
  for (const namespace of [
    ['😀'], ['😀', 'child'], ['😀', '🌻'], ['😀', '🌻', 'leaf'],
  ]) {
    await catalog.createNamespace(namespace);
  }

  const first = catalog.listNamespacesPage(['😀'], {
    pageToken: '', pageSize: 1,
  });
  assert.deepEqual(first.values, [['😀', 'child']]);
  assert.ok(first.nextPageToken);
  const second = catalog.listNamespacesPage(['😀'], {
    pageToken: first.nextPageToken, pageSize: 1,
  });
  assert.deepEqual(second.values, [['😀', '🌻']]);
  assert.equal(second.nextPageToken, null);
  assert.deepEqual(catalog.listNamespacesPage(['😀', '🌻'], {
    pageToken: '', pageSize: 10,
  }).values, [['😀', '🌻', 'leaf']]);
});
