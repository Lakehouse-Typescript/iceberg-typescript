import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const key = ['iceberg', 'events', 'first'];

function complete(db) {
  return db
    .prepare(
      'SELECT prefix_complete FROM iceberg_catalog_table_locations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    )
    .get(...key)?.prefix_complete;
}

test('checks locations after an external prefix index change', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-index-tracking-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(() => catalog.close());
  await catalog.createNamespace(['events']);
  const first = await catalog.createTable(
    { namespace: ['events'], name: 'first' },
    schema,
  );
  assert.equal(complete(catalog.db), 1);
  catalog.db
    .prepare(
      'DELETE FROM iceberg_catalog_table_location_prefixes WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    )
    .run(...key);
  assert.equal(complete(catalog.db), 0);
  const matches = await catalog.listTableLocations({
    overlappingLocation: first.metadata.location,
  });
  assert.deepEqual(matches.map((item) => item.identifier.name), ['first']);
  await assert.rejects(
    catalog.createTable({ namespace: ['events'], name: 'overlap' }, schema, {
      location: first.metadata.location,
    }),
  );
  await first.append([{ id: 1 }]);
  assert.equal(complete(catalog.db), 1);
  await catalog.renameTable(
    { namespace: ['events'], name: 'first' },
    { namespace: ['events'], name: 'renamed' },
  );
  assert.equal(
    catalog.db
      .prepare(
        'SELECT prefix_complete FROM iceberg_catalog_table_locations WHERE ' +
          'catalog_name = ? AND table_namespace = ? AND table_name = ?',
      )
      .get('iceberg', 'events', 'renamed').prefix_complete,
    1,
  );
});

test('upgrades older location indexes and recovers missing entries', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-index-upgrade-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const database = join(root, 'catalog.db');
  const options = { warehouse: join(root, 'warehouse') };
  let catalog = await SQLiteCatalog.open(database, options);
  await catalog.createNamespace(['events']);
  const id = { namespace: ['events'], name: 'first' };
  const table = await catalog.createTable(id, schema);
  catalog.close();
  const db = new DatabaseSync(database);
  try {
    const triggers = db
      .prepare(
        "SELECT name FROM sqlite_schema WHERE type = 'trigger' AND " +
          "(name LIKE 'iceberg_catalog_location_index_%' OR " +
          "name LIKE 'iceberg_catalog_table_%_prefixes_%_incomplete')",
      )
      .all();
    for (const { name } of triggers) {
      db.exec(`DROP TRIGGER "${name}"`);
    }
    db.exec('DROP INDEX iceberg_catalog_incomplete_locations');
    db.exec(
      'ALTER TABLE iceberg_catalog_table_locations DROP COLUMN prefix_complete',
    );
    db.prepare(
      'DELETE FROM iceberg_catalog_table_locations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);
    db.exec('DELETE FROM iceberg_catalog_table_location_dirty');
  } finally {
    db.close();
  }
  catalog = await SQLiteCatalog.open(database, options);
  try {
    const locations = await catalog.listTableLocations({ identifier: id });
    assert.equal(locations[0].location, table.metadata.location);
    assert.equal(complete(catalog.db), 1);
  } finally {
    catalog.close();
  }
});
