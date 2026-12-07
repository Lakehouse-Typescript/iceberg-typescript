import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createPostgreSQLCatalog, createRestClientCatalog, createSQLiteCatalog,
} from './adapters.mjs';

const connection = process.env.ICEBERG_POSTGRES_TEST_URL;
const options = { allowCrossNamespaceRegistration: true };
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

for (const [name, open, skip] of [
  ['SQLite', () => createSQLiteCatalog(options)],
  ['REST', () => createRestClientCatalog(options)],
  ['PostgreSQL', () => createPostgreSQLCatalog(connection, options),
    !connection],
]) {
  test(`${name} recovers unregistered metadata in another namespace`, { skip },
    async (t) => {
      const catalog = await open();
      t.after(() => catalog.close());
      const source = { namespace: ['sales'], name: 'orders' };
      const target = { namespace: ['recovery'], name: 'orders' };
      await catalog.createNamespace(source.namespace);
      await catalog.createNamespace(target.namespace);
      const created = await catalog.createTable(source, schema);
      const original = await created.append([{ id: 1 }]);
      await assert.rejects(
        catalog.registerTable(target, original.metadataLocation),
      );
      assert.equal(await catalog.tableExists(target), false);

      const removed = await catalog.unregisterTable(source);
      await catalog.registerTable(target, removed.metadataLocation);
      const registered = await catalog.loadTable(target);
      assert.equal(registered.metadataLocation, removed.metadataLocation);
      assert.equal(registered.metadata.location, original.metadata.location);
      assert.equal(registered.metadata['table-uuid'],
        original.metadata['table-uuid']);
      const appended = await registered.append([{ id: 2 }]);
      const ids = await Array.fromAsync(appended.scan(), ({ id }) => id);
      assert.deepEqual(ids.sort((left, right) => left - right), [1, 2]);
      const detachedAgain = await catalog.unregisterTable(target);
      await catalog.registerTable(target, detachedAgain.metadataLocation);
      assert.equal((await catalog.loadTable(target)).metadataLocation,
        detachedAgain.metadataLocation);
    });
}

test('keeps registration in the original namespace by default', async (t) => {
  const catalog = await createSQLiteCatalog();
  t.after(() => catalog.close());
  const source = { namespace: ['sales'], name: 'orders' };
  const target = { namespace: ['recovery'], name: 'orders' };
  await catalog.createNamespace(source.namespace);
  await catalog.createNamespace(target.namespace);
  await catalog.createTable(source, schema);
  const removed = await catalog.unregisterTable(source);
  await assert.rejects(catalog.registerTable(target, removed.metadataLocation),
    /must be inside their namespace location/);
  await catalog.registerTable(source, removed.metadataLocation);
});
