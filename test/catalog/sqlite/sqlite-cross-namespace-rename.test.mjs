import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';

test('cross-namespace renames require approval and remain writable', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-cross-namespace-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const database = join(root, 'catalog.sqlite');
  const warehouse = join(root, 'warehouse');
  let catalog = await SQLiteCatalog.open(database, { warehouse });
  try {
    await catalog.createNamespace(['source']);
    await catalog.createNamespace(['destination']);
    const from = { namespace: ['source'], name: 'events' };
    const to = { namespace: ['destination'], name: 'events' };
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const table = await catalog.createTable(from, schema);
    await table.append([{ id: 1 }]);
    await assert.rejects(catalog.renameTable(from, to), {
      icebergCode: 'INVALID_ARGUMENT',
    });
    assert.equal(await catalog.tableExists(from), true);
    assert.equal(await catalog.tableExists(to), false);
    catalog.close();
    catalog = await SQLiteCatalog.open(database, {
      warehouse,
      allowCrossNamespaceRegistration: true,
    });
    await catalog.renameTable(from, to);
    const moved = await catalog.loadTable(to);
    const updated = await moved.append([{ id: 2 }]);
    assert.deepEqual(
      (await Array.fromAsync(updated.scan())).map(({ id }) => id).sort(),
      [1, 2],
    );
  } finally {
    catalog.close();
  }
});
