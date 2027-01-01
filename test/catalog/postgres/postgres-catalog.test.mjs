import assert from 'node:assert/strict';
import { access, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { CommitConflictError } from '../../../dist/entrypoints/table.js';
import { PostgreSQLCatalog } from '../../../dist/entrypoints/sql.js';
import {
  functionSql,
  viewSql,
} from '../../../dist/entrypoints/catalog-metadata.js';
import { localPath } from '../../../dist/io/local/path.js';
import {
  connectionString,
  fixture,
  readRows,
  schema,
} from '../postgres-catalog-fixture.mjs';

const definition = (number) => ({
  schema,
  representations: [
    { type: 'sql', dialect: 'spark', sql: 'SELECT ' + number + ' AS id' },
  ],
});

test(
  'PostgreSQL preserves a namespace after removing its only property',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const catalog = await PostgreSQLCatalog.open(db, {
      warehouse, name: 'default',
    });
    await db.query(
      'INSERT INTO iceberg_namespace_properties ' +
        '(catalog_name, namespace, property_key, property_value) ' +
        "VALUES ('default', 'legacy', 'owner', 'ops')",
    );
    assert.deepEqual(await catalog.updateNamespaceProperties(['legacy'], {
      removals: ['owner', 'missing'],
    }), { updated: [], removed: ['owner'], missing: ['missing'] });
    const properties = await catalog.loadNamespace(['legacy']);
    assert.equal(properties.owner, undefined);
    assert.equal(properties.exists, undefined);
    assert.equal(await catalog.dropNamespace(['legacy']), true);
  },
);

test(
  'PostgreSQL catalogs publish and roll back functions without sharing table pointers',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const [first, second] = await Promise.all([
      PostgreSQLCatalog.open(db, { warehouse }),
      PostgreSQLCatalog.open(db, { warehouse }),
    ]);
    const id = { namespace: ['routines'], name: 'score' };
    const body = (sql) => ({
      representations: [{ type: 'sql', dialect: 'spark', sql }],
    });
    const definition = {
      parameters: [{ name: 'x', type: 'int' }],
      returnType: 'int',
      ...body('x + 1'),
    };
    await assert.rejects(first.loadFunction(id), /No such PostgreSQL function/);
    const original = await first.createFunction(id, [definition]);
    assert.deepEqual(await second.listNamespaces(), [id.namespace]);
    assert.deepEqual(await second.listFunctions(id.namespace), [id]);
    assert.deepEqual(await second.listTables(id.namespace), []);
    await assert.rejects(
      first.dropNamespace(id.namespace),
      /namespace is not empty/,
    );
    await second.createTable(id, schema);
    assert.deepEqual(await first.listTables(id.namespace), [id]);
    assert.deepEqual(
      await Array.fromAsync(first.iterateTables(id.namespace)),
      [id],
    );
    const replacement = await second.replaceFunction(id, 'int', body('x + 2'), {
      expectedMetadataLocation: original.metadataLocation,
    });
    await assert.rejects(
      first.rollbackFunction(id, 'int', 1, {
        expectedMetadataLocation: original.metadataLocation,
      }),
      CommitConflictError,
    );
    await first.rollbackFunction(id, 'int', 1, {
      expectedMetadataLocation: replacement.metadataLocation,
    });
    const current = await second.loadFunction(id);
    assert.equal(functionSql(current.metadata, 'int', 'spark').sql, 'x + 1');
    assert.equal(current.metadata['definition-log'].length, 3);
    assert.equal(
      (await db.query('SELECT count(*)::int AS count FROM iceberg_tables'))
        .rows[0].count,
      1,
    );
  },
);

test(
  'PostgreSQL reuses soft-deleted table names and keeps prior records restorable',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const catalog = await PostgreSQLCatalog.open(db, { warehouse });
    const id = { namespace: ['events'], name: 'records' };
    await catalog.createNamespace(id.namespace);
    const original = await (await catalog.createTable(id, schema))
      .append([{ id: 1n }]);
    const deletedAt = Date.now();
    const deletion = await catalog.softDeleteTabular(
      id,
      'table',
      deletedAt + 60_000,
      deletedAt,
      original.metadata.location,
    );
    assert.ok(deletion);

    const replacement = await catalog.createTable(id, schema, {
      location: join(warehouse, 'events', 'records-replacement'),
    });
    assert.notEqual(
      replacement.metadata.location,
      original.metadata.location,
    );
    await assert.rejects(
      catalog.restoreDeletedTabular(deletion.id),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );
    assert.ok((await catalog.listDeletedTabularsPage({
      catalogName: catalog.name,
      pageToken: '',
      pageSize: 10,
    })).values.some(({ id: deletedId }) => deletedId === deletion.id));

    const replacementDeletion = await catalog.softDeleteTabular(
      id,
      'table',
      Date.now() + 60_000,
      Date.now(),
      replacement.metadata.location,
    );
    assert.ok(replacementDeletion);
    assert.equal((await catalog.listDeletedTabularsPage({
      catalogName: catalog.name,
      pageToken: '',
      pageSize: 10,
    })).values.filter((entry) =>
      entry.identifier.name === id.name
    ).length, 2);

    assert.equal(await catalog.restoreDeletedTabular(deletion.id), true);
    assert.deepEqual(await readRows(await catalog.loadTable(id)), [1n]);
    assert.deepEqual((await catalog.listDeletedTabularsPage({
      catalogName: catalog.name,
      pageToken: '',
      pageSize: 10,
    })).values.map(({ id: deletedId }) => deletedId),
    [replacementDeletion.id]);
  },
);

test(
  'PostgreSQL shares table pointers, preserves files on drop, and isolates namespace changes',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const options = { warehouse, strictNamespaces: true };
    await assert.rejects(
      PostgreSQLCatalog.open(db, { ...options, initialize: false }),
      /tables are missing/,
    );
    const [catalog, other] = await Promise.all([
      PostgreSQLCatalog.open(db, options),
      PostgreSQLCatalog.open(db, options),
    ]);
    const namespace = ['events_%', 'daily'];
    const id = { namespace, name: 'records' };
    await assert.rejects(
      catalog.createTable(id, schema),
      /No such PostgreSQL namespace/,
    );
    await catalog.createNamespace(namespace, { owner: 'ops' });
    assert.deepEqual(await other.listNamespaces(), [['events_%']]);
    assert.deepEqual(await catalog.listNamespaces(['events_%']), [namespace]);
    assert.equal(await catalog.namespaceExists(['eventsX']), false);
    assert.equal((await catalog.loadNamespace(namespace)).owner, 'ops');
    assert.deepEqual(
      await catalog.updateNamespaceProperties(namespace, {
        updates: { team: 'data' },
        removals: ['owner', 'missing'],
      }),
      { updated: ['team'], removed: ['owner'], missing: ['missing'] },
    );
    const original = await catalog.createTable(id, schema, {
      formatVersion: 3,
      properties: {
        'write.metadata.compression-codec': 'gzip',
        'write.metadata.path': 'custom/metadata',
      },
    });
    const same = await other.loadTable(id);
    const results = await Promise.allSettled([
      original.append([{ id: 1n }], { retries: 0 }),
      same.append([{ id: 2n }], { retries: 0 }),
    ]);
    const committed = results.find(
      (result) => result.status === 'fulfilled',
    ).value;
    assert.equal(
      results.filter((result) => result.status === 'fulfilled').length,
      1,
    );
    assert.ok(
      results.find((result) => result.status === 'rejected').reason instanceof
        CommitConflictError,
    );
    assert.equal(committed.metadataVersion, 1);
    assert.equal(await (await other.loadTable(id)).countRows(), 1n);
    const metadataDirectory = join(
      warehouse,
      ...namespace,
      id.name,
      'custom',
      'metadata',
    );
    assert.equal(
      (await readdir(metadataDirectory)).filter((file) =>
        file.endsWith('.metadata.json'),
      ).length,
      2,
    );
    assert.equal(
      localPath(
        committed.metadata.snapshots[0]['manifest-list'],
      ).startsWith(metadataDirectory + '/'),
      true,
    );
    const {
      rows: [pointer],
    } = await db.query(
      'SELECT metadata_location, previous_metadata_location FROM ' +
        'iceberg_tables',
    );
    assert.deepEqual(pointer, {
      metadata_location: committed.metadataLocation,
      previous_metadata_location: original.metadataLocation,
    });
    await assert.rejects(catalog.dropNamespace(namespace), /not empty/);
    const renamed = { namespace, name: 'renamed' };
    await catalog.renameTable(id, renamed);
    assert.deepEqual(await other.listTables(namespace), [renamed]);
    assert.equal(await catalog.dropTable(renamed), true);
    assert.equal(await other.tableExists(renamed), false);
    await access(localPath(committed.metadataLocation));
    assert.equal(
      (await catalog.registerTable(id, committed.metadataLocation))
        .metadataLocation,
      committed.metadataLocation,
    );
    assert.equal(await catalog.dropTable(id), true);
    assert.equal(await catalog.dropNamespace(namespace), true);
  },
);

test(
  'PostgreSQL can edit a v0 catalog when Java adds the record type column',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    await db.query(
      'CREATE TABLE iceberg_tables (catalog_name varchar(255), ' +
        'table_namespace varchar(255), table_name varchar(255), ' +
        ('metadata_location varchar(1000), previous_metadata_location ' +
          'varchar(1000), PRIMARY KEY (catalog_name, table_namespace, ' +
          'table_name))'),
    );
    const catalog = await PostgreSQLCatalog.open(db, { warehouse });
    const namespace = ['events'];
    const id = { namespace, name: 'records' };
    const created = await catalog.createTable(id, schema, { formatVersion: 1 });
    assert.equal((await catalog.loadTable(id)).metadata['format-version'], 1);
    const before = await db.query(
      'SELECT 1 FROM pg_attribute WHERE attrelid = ' +
        "'iceberg_tables'::regclass AND attname = 'iceberg_type'",
    );
    assert.equal(before.rowCount, 0);
    const [v0] = await catalog.transaction([id], async (tx) => {
      await tx.table(id).append([{ id: 2n }]);
    });
    assert.equal(v0.metadataVersion, 1);
    await assert.rejects(
      catalog.listViews(namespace),
      /require JDBC schema v1/,
    );
    await db.query(
      'ALTER TABLE iceberg_tables ADD COLUMN iceberg_type varchar(5)',
    );
    const view = { namespace, name: 'view' };
    await db.query(
      "INSERT INTO iceberg_tables VALUES ('iceberg', 'events', 'view', " +
        "$1, NULL, 'VIEW')",
      [created.metadataLocation],
    );
    await assert.rejects(
      catalog.transaction([id, view], () =>
        assert.fail('view ran table callback'),
      ),
      /No such PostgreSQL table/,
    );
    assert.deepEqual(await catalog.listTables(namespace), [id]);
    assert.equal(await catalog.dropTable(view), false);
    assert.equal((await created.append([{ id: 3n }])).metadataVersion, 2);
    assert.equal(await catalog.viewExists(view), true);
  },
);

test(
  'PostgreSQL upgrades JDBC v0 catalogs explicitly and retains their table pointers',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    await db.query(
      'CREATE TABLE iceberg_tables (catalog_name varchar(255), ' +
        'table_namespace varchar(255), table_name varchar(255), ' +
        ('metadata_location varchar(1000), previous_metadata_location ' +
          'varchar(1000), PRIMARY KEY (catalog_name, table_namespace, ' +
          'table_name))'),
    );
    const first = await PostgreSQLCatalog.open(db, { warehouse });
    const second = await PostgreSQLCatalog.open(db, { warehouse });
    const namespace = ['data'];
    const id = { namespace, name: 'records' };
    const table = await first.createTable(id, schema);
    await assert.rejects(
      first.createView({ namespace, name: 'summary' }, definition(1)),
      /require JDBC schema v1/,
    );
    assert.deepEqual(
      (
        await Promise.all([first.upgradeSchema(), second.upgradeSchema()])
      ).sort(),
      [false, true],
    );
    assert.equal(
      (await second.loadTable(id)).metadataLocation,
      table.metadataLocation,
    );
    const view = { namespace, name: 'summary' };
    await second.createView(view, definition(1));
    assert.deepEqual(await first.listViews(namespace), [view]);
  },
);

test(
  'PostgreSQL versions views and keeps view and table pointers separate',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const catalog = await PostgreSQLCatalog.open(db, {
      warehouse,
      strictNamespaces: true,
    });
    const namespace = ['data'];
    const id = { namespace, name: 'summary' };
    await assert.rejects(
      catalog.createView(id, definition(1)),
      /No such PostgreSQL namespace/,
    );
    await catalog.createNamespace(namespace);
    const table = { namespace, name: 'records' };
    await catalog.createTable(table, schema);
    const first = await catalog.createView(id, definition(1));
    assert.deepEqual(await catalog.listTables(namespace), [table]);
    assert.deepEqual(await catalog.listViews(namespace), [id]);
    assert.equal(await catalog.tableExists(id), false);
    assert.equal(await catalog.viewExists(table), false);
    assert.equal(await catalog.dropTable(id), false);
    assert.equal(await catalog.dropView(table), false);
    await assert.rejects(catalog.createTable(id, schema), {
      icebergCode: 'CATALOG_ALREADY_EXISTS',
    });
    await assert.rejects(
      catalog.createView(table, definition(1)),
      CommitConflictError,
    );
    await assert.rejects(
      catalog.loadView(id, { expectedUuid: 'wrong' }),
      /UUID changed/,
    );

    const second = await catalog.replaceView(id, definition(2), {
      expectedMetadataLocation: first.metadataLocation,
    });
    assert.equal(viewSql(second.metadata, 'spark').sql, 'SELECT 2 AS id');
    assert.equal(
      (await catalog.replaceView(id, definition(2))).metadataLocation,
      second.metadataLocation,
    );
    await assert.rejects(
      catalog.rollbackView(id, 1, {
        expectedMetadataLocation: first.metadataLocation,
      }),
      CommitConflictError,
    );
    const rolled = await catalog.rollbackView(id, 1, {
      expectedMetadataLocation: second.metadataLocation,
    });
    assert.equal(viewSql(rolled.metadata, 'spark').sql, 'SELECT 1 AS id');
    const {
      rows: [pointer],
    } = await db.query(
      'SELECT metadata_location, previous_metadata_location FROM ' +
        "iceberg_tables WHERE iceberg_type = 'VIEW'",
    );
    assert.deepEqual(pointer, {
      metadata_location: rolled.metadataLocation,
      previous_metadata_location: second.metadataLocation,
    });

    const renamed = { namespace, name: 'renamed' };
    await assert.rejects(catalog.renameView(id, table), CommitConflictError);
    await catalog.renameView(id, renamed);
    assert.equal(await catalog.viewExists(id), false);
    assert.equal(await catalog.dropView(renamed), true);
    await access(new URL(rolled.metadataLocation));
    assert.equal(
      (await catalog.registerView(id, new URL(rolled.metadataLocation)))
        .metadataLocation,
      rolled.metadataLocation,
    );
    assert.equal(
      viewSql((await catalog.loadView(id)).metadata, 'spark').sql,
      'SELECT 1 AS id',
    );
  },
);

test(
  'PostgreSQL view commits detect races and confirm a lost response',
  { skip: !connectionString, timeout: 10_000 },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const arrived = Promise.withResolvers();
    let updates = 0;
    let loseResponse = false;
    const pool = {
      connect: () => db.connect(),
      async query(sql, values) {
        if (!sql.startsWith('UPDATE iceberg_tables SET metadata_location')) {
          return db.query(sql, values);
        }
        if (++updates === 2) {
          arrived.resolve();
        }
        await arrived.promise;
        const result = await db.query(sql, values);
        if (loseResponse) {
          throw new Error('fixture connection lost after update');
        }
        return result;
      },
    };
    const catalog = await PostgreSQLCatalog.open(pool, { warehouse });
    const id = { namespace: ['events'], name: 'summary' };
    const first = await catalog.createView(id, definition(1));
    const outcomes = await Promise.allSettled(
      [2, 3].map((number) =>
        catalog.replaceView(id, definition(number), {
          expectedMetadataLocation: first.metadataLocation,
        }),
      ),
    );
    assert.equal(
      outcomes.filter((result) => result.status === 'fulfilled').length,
      1,
    );
    assert.ok(
      outcomes.find((result) => result.status === 'rejected').reason instanceof
        CommitConflictError,
    );
    assert.equal(
      (await readdir(new URL('.', first.metadataLocation))).length,
      2,
    );

    loseResponse = true;
    const recovered = await catalog.replaceView(id, definition(4));
    const committed = await catalog.loadView(id);
    assert.equal(recovered.metadataLocation, committed.metadataLocation);
    await access(new URL(committed.metadataLocation));
    assert.equal(viewSql(committed.metadata, 'spark').sql, 'SELECT 4 AS id');
  },
);

test(
  'PostgreSQL confirms a lost response from retained metadata after later commits',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const reader = await PostgreSQLCatalog.open(db, { warehouse });
    const id = { namespace: ['events'], name: 'records' };
    let proofReads = 0;
    let published;
    const pool = {
      async connect() {
        const client = await db.connect();
        return {
          async query(sql, values) {
            const result = await client.query(sql, values);
            if (sql.startsWith('UPDATE iceberg_tables SET metadata_location')) {
              published = values[4];
            }
            if (sql === 'COMMIT' && published !== undefined) {
              const committed = await reader.loadTable(id);
              const later = await committed.append([{ id: 8n }]);
              await later.append([{ id: 9n }]);
              throw new Error('fixture connection lost after commit');
            }
            return result;
          },
          release: (destroy) => client.release(destroy),
        };
      },
      async query(sql, values) {
        const result = await db.query(sql, values);
        if (
          sql.startsWith(
            'SELECT metadata_location, previous_metadata_location',
          ) &&
          ++proofReads === 1
        ) {
          return { rows: [] };
        }
        return result;
      },
    };
    const catalog = await PostgreSQLCatalog.open(pool, { warehouse });
    const created = await catalog.createTable(id, schema, {
      properties: { 'commit.status-check.min-wait-ms': '0' },
    });
    const recovered = await created.append([{ id: 7n }]);
    assert.equal(proofReads, 2);
    assert.equal(recovered.metadataLocation, published);
    const committed = await catalog.loadTable(id);
    assert.deepEqual(await readRows(committed), [7n, 8n, 9n]);
  },
);

test(
  'PostgreSQL metadata cleanup protects pointers held by another catalog',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const catalog = await PostgreSQLCatalog.open(db, { warehouse });
    const other = await PostgreSQLCatalog.open(db, {
      warehouse,
      name: 'other',
    });
    const id = { namespace: ['events'], name: 'records' };
    const first = await catalog.createTable(id, schema, {
      properties: {
        'write.metadata.delete-after-commit.enabled': 'true',
        'write.metadata.previous-versions-max': '1',
      },
    });
    await other.registerTable(id, localPath(first.metadataLocation));
    const second = await first.updateProperties({ step: 'one' });
    const third = await second.updateProperties({ step: 'two' });
    await third.updateProperties({ step: 'three' });
    await access(new URL(first.metadataLocation));
    await assert.rejects(access(new URL(second.metadataLocation)), {
      code: 'ENOENT',
    });
    assert.equal(
      (await other.loadTable(id)).metadata['table-uuid'],
      first.metadata['table-uuid'],
    );
  },
);

test('root listings and guarded same-namespace PostgreSQL renames',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const catalog = await PostgreSQLCatalog.open(db, { warehouse });
    assert.deepEqual(await catalog.listTables([]), []);
    assert.deepEqual(await catalog.listViews([]), []);
    const page = await catalog.listTablesPage([], { pageSize: 1, pageToken: '' });
    assert.deepEqual(page.values, []);
    const id = { namespace: ['events'], name: 'records' };
    const table = await catalog.createTable(id, schema);
    await catalog.renameTable(id, id);
    const { rows } = await db.query(
      'SELECT table_name FROM iceberg_catalog_table_locations',
    );
    assert.deepEqual(rows, [{ table_name: id.name }]);
    const next = { ...id, name: 'renamed' };
    await assert.rejects(catalog.renameTable(id, next, {
      expectedMetadataLocation: 'stale',
    }), CommitConflictError);
    await catalog.renameTable(id, next, {
      expectedMetadataLocation: table.metadataLocation,
    });
    assert.deepEqual(await catalog.listTables(id.namespace), [next]);
  });
