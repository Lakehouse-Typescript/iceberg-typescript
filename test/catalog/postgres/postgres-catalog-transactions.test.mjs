import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { test } from 'node:test';
import { CommitConflictError } from '../../../dist/entrypoints/table.js';
import {
  PostgreSQLCatalog,
  PostgreSQLTransactionUnknownError,
} from '../../../dist/entrypoints/sql.js';
import {
  connectionString,
  fixture,
  readRows,
  schema,
} from '../postgres-catalog-fixture.mjs';

const batchIds = [
  { namespace: ['sales'], name: 'orders' },
  { namespace: ['warehouse', 'main'], name: 'inventory' },
  { namespace: ['warehouse', 'main'], name: 'lookup' },
];

async function batchTables(catalog, properties) {
  return Promise.all(
    batchIds.map(async (id, index) => {
      const table = await catalog.createTable(id, schema, {
        formatVersion: index + 1,
        properties,
      });
      return table.append([{ id: 1n }]);
    }),
  );
}

test(
  'PostgreSQL publishes staged tables together and returns them in declared order',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const [catalog, reader] = await Promise.all([
      PostgreSQLCatalog.open(db, { warehouse }),
      PostgreSQLCatalog.open(db, { warehouse }),
    ]);
    const [orders, inventory, lookup] = batchIds;
    const base = await batchTables(catalog);
    let draft;
    const [updatedLookup, updatedInventory, updatedOrders] =
      await catalog.transaction([lookup, inventory, orders], async (tx) => {
        draft = tx;
        await tx.table(inventory).append([{ id: 5n }]);
        await tx.table(orders).append([{ id: 2n }]);
        await tx.table(inventory).updateProperties({ batch: 'applied' });
        assert.deepEqual(await readRows(tx.table(inventory)), [1n, 5n]);
        assert.deepEqual(await readRows(tx.table(lookup)), [1n]);
        const visible = await Promise.all(
          batchIds.map((id) => reader.loadTable(id)),
        );
        assert.deepEqual(
          visible.map((table) => table.metadataLocation),
          base.map((table) => table.metadataLocation),
        );
      });
    assert.throws(() => draft.table(orders), /transaction is closed/);
    assert.equal(updatedLookup.metadataLocation, base[2].metadataLocation);
    assert.equal(updatedInventory.metadata.properties.batch, 'applied');
    assert.equal(updatedInventory.metadataVersion, base[1].metadataVersion + 1);
    assert.deepEqual(await readRows(await reader.loadTable(inventory)), [
      1n,
      5n,
    ]);
    assert.deepEqual(await readRows(await reader.loadTable(orders)), [1n, 2n]);
    const { rows } = await db.query(
      'SELECT table_name, metadata_location, ' +
        'previous_metadata_location FROM iceberg_tables WHERE table_name ' +
        "IN ('orders', 'inventory')",
    );
    assert.deepEqual(
      Object.fromEntries(
        rows.map((row) => [
          row.table_name,
          [row.metadata_location, row.previous_metadata_location],
        ]),
      ),
      {
        orders: [updatedOrders.metadataLocation, base[0].metadataLocation],
        inventory: [
          updatedInventory.metadataLocation,
          base[1].metadataLocation,
        ],
      },
    );
  },
);

test(
  'PostgreSQL rolls back a batch when a read-only participant changes',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const catalog = await PostgreSQLCatalog.open(db, { warehouse });
    const [orders, inventory, lookup] = batchIds;
    const base = await batchTables(catalog);
    const files = async (table) =>
      (
        await readdir(new URL(table.metadata.location), { recursive: true })
      ).sort();
    const before = await Promise.all(base.slice(0, 2).map(files));
    await assert.rejects(
      catalog.transaction(batchIds, async (tx) => {
        await tx.table(orders).append([{ id: 4n }]);
        await tx.table(inventory).append([{ id: 2n }]);
        assert.deepEqual(await readRows(tx.table(lookup)), [1n]);
        await base[2].append([{ id: 9n }]);
      }),
      CommitConflictError,
    );
    const [currentOrders, currentInventory, currentLookup] = await Promise.all(
      batchIds.map((id) => catalog.loadTable(id)),
    );
    assert.equal(currentOrders.metadataLocation, base[0].metadataLocation);
    assert.equal(currentInventory.metadataLocation, base[1].metadataLocation);
    assert.deepEqual(await readRows(currentLookup), [1n, 9n]);
    assert.deepEqual(
      await Promise.all([currentOrders, currentInventory].map(files)),
      before,
    );
  },
);

test(
  'PostgreSQL batches using opposite table orders serialize without mixing their writes',
  { skip: !connectionString, timeout: 15_000 },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const catalog = await PostgreSQLCatalog.open(db, { warehouse });
    const [orders, inventory] = batchIds;
    await batchTables(catalog);
    const ready = Promise.withResolvers();
    let staged = 0;
    const write = (ids, id) =>
      catalog.transaction(ids, async (tx) => {
        for (const table of ids) {
          await tx.table(table).append([{ id }]);
        }
        if (++staged === 2) {
          ready.resolve();
        }
        await ready.promise;
      });
    const results = await Promise.allSettled([
      write([orders, inventory], 2n),
      write([inventory, orders], 3n),
    ]);
    assert.equal(
      results.filter((result) => result.status === 'fulfilled').length,
      1,
    );
    const failed = results.find((result) => result.status === 'rejected');
    assert.ok(failed.reason instanceof CommitConflictError);
    const id = results[0].status === 'fulfilled' ? 2n : 3n;
    for (const table of [orders, inventory]) {
      assert.deepEqual(await readRows(await catalog.loadTable(table)), [
        1n,
        id,
      ]);
    }
  },
);

test(
  'PostgreSQL cleans up a failed update, confirms a lost batch reply, and retains unverified files',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    let fault;
    let rollbacks = 0;
    let destroyed = 0;
    const pool = {
      query: (sql, values) => {
        if (
          fault === 'unverified' &&
          sql.startsWith('SELECT metadata_location, previous_metadata_location')
        ) {
          return Promise.reject(new Error('status read unavailable'));
        }
        return db.query(sql, values);
      },
      async connect() {
        const client = await db.connect();
        return {
          async query(sql, values) {
            if (sql === 'ROLLBACK') {
              rollbacks++;
            }
            const result = await client.query(sql, values);
            if (
              fault === 'update' &&
              sql.startsWith('UPDATE iceberg_tables SET metadata_location')
            ) {
              throw new Error('lost UPDATE reply');
            }
            if (
              (fault === 'commit' || fault === 'unverified') &&
              sql === 'COMMIT'
            ) {
              throw new Error('lost COMMIT reply');
            }
            return result;
          },
          release(destroy) {
            if (destroy) {
              destroyed++;
            }
            client.release(destroy);
          },
        };
      },
    };
    const catalog = await PostgreSQLCatalog.open(pool, { warehouse });
    const base = await batchTables(catalog, {
      'commit.status-check.min-wait-ms': '0',
    });
    const ids = batchIds.slice(0, 2);
    const files = async () =>
      (await readdir(warehouse, { recursive: true })).sort();
    const before = await files();
    const write = (value = 2n) =>
      catalog.transaction(ids, async (tx) => {
        for (const id of ids) {
          await tx.table(id).append([{ id: value }]);
        }
      });
    fault = 'update';
    await assert.rejects(write(), /lost UPDATE reply/);
    assert.deepEqual(await files(), before);
    assert.deepEqual(
      (await Promise.all(ids.map((id) => catalog.loadTable(id)))).map(
        (table) => table.metadataLocation,
      ),
      base.slice(0, 2).map((table) => table.metadataLocation),
    );
    fault = 'commit';
    const confirmed = await write();
    for (const table of confirmed) {
      assert.deepEqual(await readRows(table), [1n, 2n]);
    }
    fault = 'unverified';
    let reported;
    await assert.rejects(write(3n), (error) => {
      assert.ok(error instanceof PostgreSQLTransactionUnknownError);
      assert.match(error.cause.message, /lost COMMIT reply/);
      reported = error.metadataLocations;
      return true;
    });
    const current = await Promise.all(ids.map((id) => catalog.loadTable(id)));
    assert.deepEqual(
      current.map((table) => table.metadataLocation),
      reported,
    );
    for (const table of current) {
      assert.deepEqual(await readRows(table), [1n, 2n, 3n]);
    }
    assert.equal(rollbacks, 1);
    assert.equal(destroyed, 2);
  },
);
