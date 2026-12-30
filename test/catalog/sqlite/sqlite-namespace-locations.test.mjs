import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const invalid = { icebergCode: 'INVALID_ARGUMENT' };

test('namespace locations protect the warehouse and existing tables', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-namespace-locations-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse,
  });
  t.after(() => catalog.close());
  await catalog.createNamespace(['events']);
  const id = { namespace: ['events'], name: 'records' };
  const table = await catalog.createTable(id, schema);

  for (const [namespace, properties] of [
    [['%2e%2e'], {}],
    [['root'], { location: warehouse }],
    [['outside'], { location: join(root, 'outside') }],
    [['overlap'], { location: join(warehouse, 'events') }],
    [['events', 'records'], {}],
    [['table'], { location: join(warehouse, 'events', 'records', 'nested') }],
  ]) {
    await assert.rejects(
      catalog.createNamespace(namespace, properties),
      invalid,
    );
  }
  await catalog.createNamespace(['archive']);
  await assert.rejects(
    catalog.updateNamespaceProperties(['events'], {
      updates: { location: join(warehouse, 'elsewhere'), owner: 'new' },
    }),
    invalid,
  );
  assert.equal((await catalog.loadNamespace(['events'])).owner, undefined);
  await catalog.createNamespace(['events', 'daily']);
  const updated = await table.append([{ id: 1 }]);
  assert.deepEqual(await Array.fromAsync(updated.scan()), [{ id: 1 }]);
});

test('legacy invalid namespace locations do not block unrelated writes', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-legacy-namespace-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse,
  });
  t.after(() => catalog.close());
  await catalog.createNamespace(['events']);
  const table = await catalog.createTable(
    { namespace: ['events'], name: 'records' },
    schema,
  );
  const insert = catalog.db.prepare(
    'INSERT INTO iceberg_namespace_properties ' +
      '(catalog_name, namespace, property_key, property_value) ' +
      'VALUES (?, ?, ?, ?)',
  );
  insert.run('iceberg', 'legacy', 'exists', 'true');
  insert.run('iceberg', 'legacy', 'location', warehouse);
  insert.run('iceberg', '%2e%2e', 'exists', 'true');
  const updated = await table.append([{ id: 2 }]);
  assert.deepEqual(await Array.fromAsync(updated.scan()), [{ id: 2 }]);
  await assert.rejects(
    catalog.createTable({ namespace: ['legacy'], name: 'bad' }, schema),
    invalid,
  );
});

test('literal percent-encoded table names have distinct locations', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-percent-names-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(() => catalog.close());
  await catalog.createNamespace(['events']);
  const escaped = await catalog.createTable(
    { namespace: ['events'], name: '%41' },
    schema,
  );
  const plain = await catalog.createTable(
    { namespace: ['events'], name: 'A' },
    schema,
  );
  const first = await escaped.append([{ id: 1 }]);
  const second = await plain.append([{ id: 2 }]);
  assert.deepEqual(await Array.fromAsync(first.scan()), [{ id: 1 }]);
  assert.deepEqual(await Array.fromAsync(second.scan()), [{ id: 2 }]);
});

test('namespace checks refresh local aliases on each write', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-namespace-alias-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse,
  });
  t.after(() => catalog.close());
  await catalog.createNamespace(['first']);
  await catalog.createNamespace(['second']);
  const target = join(warehouse, 'third');
  await mkdir(target, { recursive: true });
  await symlink(target, join(warehouse, 'first'), 'junction');
  await assert.rejects(catalog.createNamespace(['third']), invalid);
  await rm(join(warehouse, 'first'));
  await catalog.createNamespace(['third']);
});
