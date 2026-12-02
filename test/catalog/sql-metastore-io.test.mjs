import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Pool } from 'pg';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from '../../dist/entrypoints/sql.js';

const connectionString = process.env.ICEBERG_POSTGRES_TEST_URL;
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ name: 'id', id: 1, type: 'int', required: true }],
};
const id = { namespace: ['remote'], name: 'events' };

function storage(warehouse = 'memory://warehouse/tables') {
  const objects = new Map();
  const read = async (location) => {
    const file = objects.get(location);
    if (!file) {
      throw Object.assign(new Error('Object missing'), { code: 'ENOENT' });
    }
    return file;
  };
  const io = {
    read,
    async size(location) {
      return BigInt((await read(location)).length);
    },
    async write(location, bytes) {
      assert.ok(location.startsWith(warehouse + '/'), location);
      if (objects.has(location)) {
        throw new Error('Object already exists');
      }
      objects.set(location, Buffer.from(bytes));
    },
    async delete(location) {
      objects.delete(location);
    },
  };
  return { objects, io };
}

for (const adapter of ['SQLite', 'PostgreSQL']) {
  test(
    `${adapter} publishes and purges table data through configured storage`,
    {
      skip: adapter === 'PostgreSQL' && !connectionString,
    },
    async (t) => {
      const { io, objects } = storage();
      const options = { fileIO: io, warehouse: 'memory://warehouse/tables' };
      let catalog;
      if (adapter === 'SQLite') {
        catalog = await SQLiteCatalog.open(':memory:', options);
        t.after(() => catalog.close());
      } else {
        const admin = new Pool({ connectionString });
        const schemaName = 'test_' + randomUUID().replaceAll('-', '');
        await admin.query('CREATE SCHEMA ' + schemaName);
        const pool = new Pool({
          connectionString,
          options: '-c search_path=' + schemaName,
        });
        t.after(async () => {
          await pool.end();
          await admin.query('DROP SCHEMA ' + schemaName + ' CASCADE');
          await admin.end();
        });
        catalog = await PostgreSQLCatalog.open(pool, options);
      }
      const initial = await catalog.createTable(id, schema, {
        formatVersion: 4,
      });
      assert.equal(
        initial.metadata.location,
        'memory://warehouse/tables/remote/events',
      );
      const appended = await initial.append([{ id: 1 }]);
      assert.ok(objects.has(appended.metadataLocation));
      const [committed] = await catalog.transaction([id], async (tx) => {
        await tx.table(id).append([{ id: 2 }]);
      });
      assert.deepEqual(
        (await Array.fromAsync(committed.scan())).map((row) => row.id).sort(),
        [1, 2],
      );
      const [data] = await committed.planFiles();
      const alias = { ...id, name: 'alias' };
      await assert.rejects(
        catalog.registerTable(alias, committed.metadataLocation),
        { icebergCode: 'INVALID_ARGUMENT' },
      );
      assert.ok(objects.has(data.file.path));
      await assert.rejects(
        async () => catalog.dropTable(id, {}),
        { icebergCode: 'INVALID_ARGUMENT' },
      );
      assert.ok(objects.has(data.file.path));
      assert.equal(await catalog.dropTable(id, { purge: false }), true);
      assert.ok(objects.has(data.file.path));
      await catalog.registerTable(id, committed.metadataLocation);
      assert.equal(await catalog.dropTable(id, true), true);
      assert.equal(objects.size, 0);
    },
  );
}

test('preserves the Azure container in SQL catalog locations', async (t) => {
  const warehouse = 'abfss://container@account.dfs.core.windows.net/tables';
  const { io } = storage(warehouse);
  const catalog = await SQLiteCatalog.open(':memory:', {
    fileIO: io,
    warehouse,
  });
  t.after(() => catalog.close());
  const table = await catalog.createTable(id, schema, { formatVersion: 4 });
  assert.equal(table.metadata.location, warehouse + '/remote/events');
  const appended = await table.append([{ id: 1 }]);
  assert.deepEqual(await Array.fromAsync(appended.scan()), [{ id: 1 }]);
});
