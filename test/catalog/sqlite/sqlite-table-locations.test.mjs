import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';
import { localFileIO } from '../../../dist/io/local/file-io.js';
import { withSQLiteAsyncTransaction } from
  '../../../dist/catalog/sql/sqlite/async-transaction.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'sqlite-table-locations-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const database = join(root, 'catalog.db');
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(database, { warehouse });
  t.after(() => catalog.close());
  await catalog.createNamespace(['events']);
  return { root, database, warehouse, catalog };
}

test('repairs missing location entries and clears dirty rows on overlap reads',
  async (t) => {
    const { catalog } = await workspace(t);
    const identifier = { namespace: ['events'], name: 'records' };
    const table = await catalog.createTable(identifier, schema);
    const key = ['iceberg', 'events', 'records'];
    catalog.db.prepare(
      'DELETE FROM iceberg_catalog_table_locations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);

    const resolved = await catalog.listTableLocations({ identifier });
    assert.equal(resolved.length, 1);
    assert.equal(resolved[0].metadataLocation, table.metadataLocation);
    assert.equal(resolved[0].location, table.metadata.location);
    assert.equal(
      catalog.db.prepare(
        'SELECT metadata_location FROM iceberg_catalog_table_locations ' +
          'WHERE catalog_name = ? AND table_namespace = ? AND table_name = ?',
      ).get(...key).metadata_location,
      table.metadataLocation,
    );

    catalog.db.prepare(
      'INSERT OR IGNORE INTO iceberg_catalog_table_location_dirty ' +
        '(catalog_name, table_namespace, table_name) VALUES (?, ?, ?)',
    ).run(...key);
    const overlapping = await catalog.listTableLocations({
      overlappingLocation: table.metadata.location,
    });
    assert.equal(overlapping.length, 1);
    assert.equal(
      catalog.db.prepare(
        'SELECT 1 FROM iceberg_catalog_table_location_dirty WHERE ' +
          'catalog_name = ? AND table_namespace = ? AND table_name = ?',
      ).get(...key),
      undefined,
    );
  },
);

test('keeps stale indexed locations visible and skips rows without pointers',
  async (t) => {
    const { root, warehouse, catalog } = await workspace(t);
    const identifier = { namespace: ['events'], name: 'records' };
    const table = await catalog.createTable(identifier, schema);
    const oldLocation = table.metadata.location;
    const newMetadata = structuredClone(table.metadata);
    newMetadata.location = join(warehouse, 'events', 'records-replaced');
    const metadataPath = join(root, 'replacement.metadata.json');
    await writeFile(metadataPath, stringifyIcebergJson(newMetadata));
    const replacementPointer = pathToFileURL(metadataPath).href;
    catalog.db.prepare(
      'UPDATE iceberg_tables SET metadata_location = ? WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(replacementPointer, 'iceberg', 'events', 'records');

    const stale = await catalog.listTableLocations();
    assert.equal(stale[0].metadataLocation, replacementPointer);
    assert.equal(stale[0].location, oldLocation);

    catalog.db.prepare(
      'UPDATE iceberg_tables SET metadata_location = NULL WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run('iceberg', 'events', 'records');
    const pending = await catalog.listTableLocations();
    assert.equal(pending[0].metadataLocation, undefined);
    assert.equal(pending[0].location, undefined);
  },
);

test('returns locations while another connection holds the SQLite write lock',
  async (t) => {
    const { catalog, database, warehouse } = await workspace(t);
    const identifier = { namespace: ['events'], name: 'records' };
    const table = await catalog.createTable(identifier, schema);
    const other = await SQLiteCatalog.open(database, { warehouse });
    t.after(() => other.close());
    catalog.db.prepare(
      'DELETE FROM iceberg_catalog_table_locations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run('iceberg', 'events', 'records');
    other.db.exec('BEGIN IMMEDIATE');
    try {
      const locations = await catalog.listTableLocations();
      assert.equal(locations[0].location, table.metadata.location);
      assert.equal(
        catalog.db.prepare(
          'SELECT 1 FROM iceberg_catalog_table_locations WHERE ' +
            'catalog_name = ? AND table_namespace = ? AND table_name = ?',
        ).get('iceberg', 'events', 'records'),
        undefined,
      );
    } finally {
      other.db.exec('ROLLBACK');
    }
    assert.equal((await catalog.listTableLocations())[0].location,
      table.metadata.location);
  },
);

test('surfaces non-lock index repair failures', async (t) => {
  const { catalog } = await workspace(t);
  const identifier = { namespace: ['events'], name: 'records' };
  await catalog.createTable(identifier, schema);
  catalog.db.prepare(
    'DELETE FROM iceberg_catalog_table_locations WHERE ' +
      'catalog_name = ? AND table_namespace = ? AND table_name = ?',
  ).run('iceberg', 'events', 'records');
  catalog.db.exec('DROP TABLE iceberg_catalog_table_location_dirty');
  await assert.rejects(catalog.listTableLocations());
});

test('returns locations without repairing during an asynchronous transaction',
  async (t) => {
    const { catalog } = await workspace(t);
    const identifier = { namespace: ['events'], name: 'records' };
    const table = await catalog.createTable(identifier, schema);
    const key = ['iceberg', 'events', 'records'];
    const indexed = () => catalog.db.prepare(
      'SELECT metadata_location FROM iceberg_catalog_table_locations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).get(...key);
    catalog.db.prepare(
      'DELETE FROM iceberg_catalog_table_locations WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(...key);

    for (const begin of [
      (hold) => catalog.withStorageTransaction(hold, () => {}),
      (hold) => withSQLiteAsyncTransaction(catalog.db, hold),
    ]) {
      let entered, release;
      const started = new Promise((resolve) => { entered = resolve; });
      const gate = new Promise((resolve) => { release = resolve; });
      const transaction = begin(async () => { entered(); await gate; });
      await started;
      try {
        const [location] = await catalog.listTableLocations({ identifier });
        assert.equal(location.location, table.metadata.location);
        assert.equal(indexed(), undefined);
      } finally {
        release();
        await transaction;
      }
    }
    await catalog.listTableLocations({ identifier });
    assert.equal(indexed().metadata_location, table.metadataLocation);
  },
);

test('propagates cancellation when a metadata read fails', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'sqlite-location-cancel-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const controller = new AbortController();
  const reason = new Error('cancel metadata lookup');
  let failRead = false;
  const fileIO = {
    ...localFileIO,
    async read(location, signal) {
      if (failRead) {
        controller.abort(reason);
        throw new Error('metadata read interrupted');
      }
      return localFileIO.read(location, signal);
    },
  };
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse,
    fileIO,
  });
  t.after(() => catalog.close());
  await catalog.createNamespace(['events']);
  const identifier = { namespace: ['events'], name: 'records' };
  await catalog.createTable(identifier, schema);
  catalog.db.prepare(
    'DELETE FROM iceberg_catalog_table_locations WHERE ' +
      'catalog_name = ? AND table_namespace = ? AND table_name = ?',
  ).run('iceberg', 'events', 'records');
  failRead = true;
  await assert.rejects(
    catalog.listTableLocations({ signal: controller.signal }),
    (error) => error === reason,
  );
});
