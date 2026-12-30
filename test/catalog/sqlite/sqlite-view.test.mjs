import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { CommitConflictError } from '../../../dist/entrypoints/table.js';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';
import {
  viewSql,
  viewVersion,
} from '../../../dist/entrypoints/catalog-metadata.js';

const namespace = ['shared', 'reports'];
const id = { namespace, name: 'daily' };
const schema = {
  type: 'struct',
  'schema-id': 9,
  fields: [{ id: 1, name: 'counter', type: 'int', required: true }],
};
const definition = (counter, options = {}) => ({
  schema,
  representations: ['spark', 'trino'].map((dialect) => ({
    type: 'sql',
    dialect,
    sql: 'SELECT ' + counter + ' AS counter',
  })),
  ...options,
});

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-view-'));
  const database = join(root, 'catalog.db');
  const warehouse = join(root, 'warehouse');
  const first = await SQLiteCatalog.open(database, {
    warehouse,
    strictNamespaces: true,
  });
  const second = await SQLiteCatalog.open(database, { warehouse });
  t.after(async () => {
    first.close();
    second.close();
    await rm(root, { recursive: true, force: true });
  });
  await first.createNamespace(namespace);
  return { first, second, metadata: join(warehouse, 'view-metadata') };
}

test(
  'SQLite views share versioned definitions and retain SQL history across multiple catalog handles',
  async (t) => {
    const { first, second, metadata } = await workspace(t);
    const options = definition(1, {
      properties: { 'write.metadata.path': pathToFileURL(metadata).href },
    });
    const created = await first.createView(id, options);
    assert.match(
      created.metadataLocation,
      /\/00000-[^/]+\.gz\.metadata\.json$/,
    );
    assert.equal(created.metadata.schemas[0]['schema-id'], 0);
    assert.deepEqual(await first.listViews(namespace), [id]);
    assert.deepEqual(await first.listTables(namespace), []);
    assert.equal(await second.viewExists(id), true);
    const loaded = await second.loadView(id, {
      expectedUuid: created.metadata['view-uuid'].toUpperCase(),
    });
    assert.deepEqual(loaded, created);
    await assert.rejects(
      second.loadView(id, { expectedUuid: 'stale' }),
      /View UUID changed/,
    );

    const unchanged = await second.replaceView(id, options);
    assert.equal(unchanged.metadataLocation, created.metadataLocation);
    const changedSchema = {
      ...schema,
      fields: [{ ...schema.fields[0], doc: 'An updated column description' }],
    };
    const secondVersion = await second.replaceView(
      id,
      definition(2, { schema: changedSchema }),
    );
    assert.equal(secondVersion.metadata['current-version-id'], 2);
    assert.deepEqual(
      secondVersion.metadata.schemas.map((item) => item['schema-id']),
      [0, 1],
    );
    assert.equal(
      viewSql(secondVersion.metadata, 'SPARK').sql,
      'SELECT 2 AS counter',
    );
    const thirdVersion = await first.replaceView(id, definition(3));
    assert.equal(thirdVersion.metadata['current-version-id'], 3);
    assert.deepEqual(
      thirdVersion.metadata.schemas.map((item) => item['schema-id']),
      [0, 1],
    );
    assert.equal(viewVersion(thirdVersion.metadata)['schema-id'], 0);
    await assert.rejects(
      first.replaceView(id, {
        ...definition(4),
        representations: [definition(4).representations[0]],
      }),
      /loss of SQL dialects: trino/,
    );

    const beforeRollback =
      thirdVersion.metadata['version-log'].at(-1)['timestamp-ms'];
    const rollback = await second.rollbackView(id, 1, {
      expectedMetadataLocation: thirdVersion.metadataLocation,
    });
    assert.equal(rollback.metadata['current-version-id'], 1);
    assert.equal(
      viewSql(rollback.metadata, 'spark').sql,
      'SELECT 1 AS counter',
    );
    const history = rollback.metadata['version-log'];
    assert.deepEqual(
      history.map((entry) => entry['version-id']),
      [1, 2, 3, 1],
    );
    assert.ok(history.at(-1)['timestamp-ms'] >= beforeRollback);

    const retained = await first.replaceView(
      id,
      definition(1, { properties: { 'version.history.num-entries': '2' } }),
    );
    assert.equal(retained.metadata['current-version-id'], 1);
    assert.deepEqual(
      retained.metadata.versions.map((item) => item['version-id']),
      [1, 3],
    );
    assert.deepEqual(
      retained.metadata['version-log'].map((entry) => entry['version-id']),
      [3, 1],
    );
    await assert.rejects(first.rollbackView(id, 2), /Unknown view version/);
    await assert.rejects(
      first.replaceView(
        id,
        definition(1, { properties: { 'version.history.num-entries': '0' } }),
      ),
      /must be a positive integer/,
    );
    const single = await first.replaceView(id, {
      ...definition(4),
      representations: [definition(4).representations[0]],
      properties: {
        'replace.drop-dialect.allowed': 'true',
        'version.history.num-entries': '1',
      },
    });
    assert.equal(single.metadata.versions.length, 1);
    assert.equal(viewSql(single.metadata, 'spark').sql, 'SELECT 4 AS counter');
    await assert.rejects(first.createTable(id, schema), {
      icebergCode: 'CATALOG_ALREADY_EXISTS',
    });
    assert.equal(await first.dropTable(id), false);
  },
);

test(
  'SQLite view writers reject stale pointers and preserve files across rename, drop, and registration',
  async (t) => {
    const { first, second, metadata } = await workspace(t);
    const created = await first.createView(
      id,
      definition(1, {
        properties: {
          'write.metadata.path': pathToFileURL(metadata).href,
          'write.metadata.compression-codec': 'none',
        },
      }),
    );
    const version = { expectedMetadataLocation: created.metadataLocation };
    const results = await Promise.allSettled([
      first.replaceView(id, definition(2), version),
      second.replaceView(id, definition(3), version),
    ]);
    const successes = results.filter((item) => item.status === 'fulfilled');
    assert.equal(successes.length, 1);
    assert.ok(
      results.find((item) => item.status === 'rejected').reason instanceof
        CommitConflictError,
    );
    const saved = await first.loadView(id);
    assert.deepEqual(saved, successes[0].value);
    assert.equal(saved.metadata['current-version-id'], 2);
    assert.match(saved.metadataLocation, /\/00001-[^/]+\.metadata\.json$/);
    assert.equal((await readdir(metadata)).length, 2);
    await assert.rejects(
      second.rollbackView(id, 1, version),
      CommitConflictError,
    );
    await assert.rejects(
      second.replaceView(id, definition(4), version),
      CommitConflictError,
    );
    assert.equal((await readdir(metadata)).length, 2);

    const tableId = { namespace, name: 'table' };
    await first.createTable(tableId, schema);
    await assert.rejects(
      first.renameView(id, tableId),
      CommitConflictError,
    );
    assert.equal(await first.dropView(tableId), false);
    assert.equal(await first.tableExists(tableId), true);
    await assert.rejects(
      first.dropNamespace(namespace),
      /namespace is not empty/,
    );

    const alias = { namespace, name: 'archive' };
    await second.renameView(id, alias);
    assert.equal(await first.viewExists(id), false);
    assert.equal(
      (await first.loadView(alias)).metadataLocation,
      saved.metadataLocation,
    );
    assert.equal(await second.dropView(alias), true);
    assert.equal(await second.dropView(alias), false);
    assert.ok((await stat(fileURLToPath(saved.metadataLocation))).isFile());
    assert.deepEqual(
      await first.registerView(id, new URL(saved.metadataLocation)),
      saved,
    );
  },
);
