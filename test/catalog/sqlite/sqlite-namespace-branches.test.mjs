import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { DatabaseSync } from 'node:sqlite';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  SQLiteCatalog,
  SQLiteRestAuthorizationStore,
} from '../../../dist/entrypoints/sql.js';

const tableSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

async function openCatalog(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-namespaces-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const database = join(root, 'catalog.db');
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(database, {
    name: 'namespace-coverage',
    warehouse,
  });
  t.after(() => catalog.close());
  return { catalog, database, warehouse };
}

function abortOn(call) {
  let calls = 0;
  return {
    throwIfAborted() {
      calls += 1;
      if (calls === call) {
        throw new Error('aborted at checkpoint');
      }
    },
  };
}

test(
  'SQLite preserves a namespace after removing its only property',
  async (t) => {
    const { catalog, database } = await openCatalog(t);
    const db = new DatabaseSync(database);
    t.after(() => db.close());
    db.exec(
      'INSERT INTO iceberg_namespace_properties ' +
        '(catalog_name, namespace, property_key, property_value) ' +
        "VALUES ('namespace-coverage', 'legacy', 'owner', 'ops')",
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

test('covers empty namespace listings, limits, and abort checkpoints', async (t) => {
  const { catalog, database, warehouse } = await openCatalog(t);
  assert.deepEqual(catalog.listNamespaceLocations(), []);
  assert.deepEqual(catalog.listNamespaceLocations({ limit: 0 }), []);
  assert.deepEqual(catalog.listNamespaceLocationProperties(), []);

  const location = join(warehouse, 'alpha');
  await catalog.createNamespace(['alpha'], { location });
  const db = new DatabaseSync(database);
  try {
    db.prepare(
      'INSERT INTO iceberg_namespace_properties ' +
        '(catalog_name, namespace, property_key, property_value) ' +
        'VALUES (?, ?, ?, ?)',
    ).run('namespace-coverage', '', 'exists', 'true');
  } finally {
    db.close();
  }

  assert.deepEqual(
    catalog.listNamespaceLocations().map(({ namespace }) => namespace),
    [['alpha']],
  );
  assert.throws(
    () => catalog.listNamespaceLocations({ signal: abortOn(2) }),
    /aborted at checkpoint/,
  );
  assert.throws(
    () => catalog.listNamespaceLocations({ signal: abortOn(4) }),
    /aborted at checkpoint/,
  );
  assert.throws(
    () => catalog.listNamespaceLocationProperties({ signal: abortOn(2) }),
    /aborted at checkpoint/,
  );
  assert.deepEqual(catalog.listNamespaceLocationProperties(), [
    { namespace: ['alpha'], location },
  ]);
});

test('removes namespace and descendant grants during namespace drop', async (t) => {
  const { catalog, database } = await openCatalog(t);
  const authorization = await SQLiteRestAuthorizationStore.open(database);
  t.after(() => authorization.close());
  const namespace = ['events'];
  await catalog.createNamespace(namespace);
  const subject = { type: 'role', id: 'readers' };
  for (const resource of [
    { type: 'namespace', namespace },
    { type: 'namespace', namespace: ['events', 'archive'] },
    {
      type: 'table',
      identifier: { namespace, name: 'orders' },
    },
  ]) {
    await authorization.grant({
      catalogId: 'namespace-coverage',
      subject,
      resource,
      action: 'table.read',
    });
  }

  assert.equal(await catalog.dropNamespace(namespace, {
    removeResourceGrants: true,
  }), true);
  assert.deepEqual(await authorization.list('namespace-coverage'), []);
});

test('covers namespace mutation and drop edge cases', async (t) => {
  const { catalog } = await openCatalog(t);
  await assert.rejects(
    catalog.createNamespace(['aborted'], {}, {
      signal: AbortSignal.abort(),
    }),
    { name: 'AbortError' },
  );
  await catalog.createNamespace(['events'], { owner: 'first' });
  await assert.rejects(
    catalog.createNamespace(['events']),
    /already exists/,
  );
  await assert.rejects(
    catalog.updateNamespaceProperties(
      ['missing'],
      { updates: { x: '1' } },
    ),
    /No such SQLite catalog namespace/,
  );
  await assert.rejects(
    catalog.updateNamespaceProperties(
      ['events'],
      { removals: ['exists'] },
    ),
    /Cannot remove.*existence property/,
  );
  await assert.rejects(
    catalog.updateNamespaceProperties(['events'], {
      updates: { owner: 'second' },
      removals: ['owner'],
    }),
    /updated and removed together/,
  );
  assert.deepEqual(
    await catalog.updateNamespaceProperties(
      ['events'],
      { updates: { owner: 'second' } },
    ),
    { updated: ['owner'], removed: [], missing: [] },
  );
  assert.deepEqual(
    await catalog.updateNamespaceProperties(
      ['events'], { removals: ['unknown'] },
    ),
    { updated: [], removed: [], missing: ['unknown'] },
  );
  await assert.rejects(
    catalog.dropNamespace([]), /Cannot drop.*root namespace/,
  );
  assert.equal(await catalog.dropNamespace(['missing']), false);
  assert.equal(await catalog.dropNamespace(['events']), true);
  catalog.close();
  catalog.close();
});

test('covers active storage transactions and rollback cleanup', async (t) => {
  const { catalog } = await openCatalog(t);
  let release;
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  const first = catalog.withStorageTransaction(
    async () => {
      assert.ok(catalog.storageTransaction instanceof Promise);
      assert.throws(() => catalog.close(), /busy with metadata storage/);
      assert.throws(() => catalog.assertStorageTransactionIdle(), /busy/);
      assert.equal(catalog.withTransaction(() => 'read', false), 'read');
      assert.throws(() => catalog.withTransaction(() => 'write'), /busy/);
      await gate;
      return 'first';
    },
    (value) => value,
  );
  const second = catalog.withStorageTransaction(
    async () => 'second',
    (value) => value,
  );
  release();
  assert.deepEqual(await Promise.all([first, second]), ['first', 'second']);
  assert.equal(catalog.withTransaction(() => 'read', false), 'read');

  assert.throws(
    () => catalog.withTransaction(() => {
      catalog.db.exec('ROLLBACK');
      throw new Error('transaction work failed');
    }),
    /transaction work failed/,
  );
  await assert.rejects(
    catalog.withStorageTransaction(
      async () => 'prepared',
      () => {
        catalog.db.exec('ROLLBACK');
        throw new Error('transaction finish failed');
      },
    ),
    /transaction finish failed/,
  );
});

test('allows an implicit namespace when strict namespace checks are off', async (t) => {
  const { catalog } = await openCatalog(t);
  const table = await catalog.createTable({
    namespace: ['implicit'],
    name: 'records',
  }, tableSchema);
  assert.equal(table.metadata.location.endsWith('/implicit/records'), true);
});
