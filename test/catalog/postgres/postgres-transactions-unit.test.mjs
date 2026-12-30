import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { PostgreSQLCatalogTableTransactions } from
  '../../../dist/catalog/sql/postgres/tables/transactions.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const id = { namespace: ['events'], name: 'records' };
const tableKey = (namespace, name) => `${namespace}.${name}`;

class FakePostgres {
  constructor(pointers = new Map()) {
    this.pointers = new Map(pointers);
    this.previous = new Map();
    this.calls = [];
    this.fault = undefined;
  }

  async query(sql, values = []) {
    return this.execute(sql, values, this.pointers);
  }

  async connect() {
    let transaction;
    const execute = async (sql, values = []) => {
      this.calls.push(sql);
      if (sql === 'BEGIN') {
        transaction = new Map(this.pointers);
        return { rows: [], rowCount: null };
      }
      if (sql === 'ROLLBACK') {
        transaction = undefined;
        return { rows: [], rowCount: null };
      }
      if (sql === 'COMMIT') {
        if (this.fault !== 'commit-before-persist') {
          this.pointers = transaction ?? this.pointers;
        }
        transaction = undefined;
        if (this.fault === 'commit-reply' ||
          this.fault === 'commit-before-persist') {
          throw new Error('connection lost during COMMIT');
        }
        return { rows: [], rowCount: null };
      }
      return this.execute(sql, values, transaction ?? this.pointers);
    };
    return {
      query: execute,
      release: (destroy) => {
        this.lastConnectionDestroyed = destroy;
      },
    };
  }

  async execute(sql, values, pointers) {
    this.calls.push(sql);
    if (sql.startsWith('SELECT (requested.position - 1)')) {
      const [, namespaces, names] = values;
      return {
        rows: namespaces.flatMap((namespace, index) => {
          const name = names[index];
          const location = this.pointers.get(tableKey(namespace, name));
          return location === undefined
            ? []
            : [{ position: index, metadata_location: location }];
        }),
        rowCount: null,
      };
    }
    if (sql.startsWith(
      'SELECT metadata_location, ' + 'previous_metadata_location',
    )) {
      const [, namespace, name] = values;
      const key = tableKey(namespace, name);
      const location = this.pointers.get(key);
      return {
        rows: location === undefined
          ? []
          : [{
            metadata_location: location,
            previous_metadata_location: this.previous.get(key),
          }],
        rowCount: null,
      };
    }
    if (sql.startsWith('SELECT metadata_location FROM iceberg_tables')) {
      const [, namespace, name] = values;
      const location = pointers.get(tableKey(namespace, name));
      return {
        rows: location === undefined ? [] : [{ metadata_location: location }],
        rowCount: null,
      };
    }
    if (sql.startsWith('UPDATE iceberg_tables SET metadata_location = $5')) {
      const [catalogName, namespace, name, expected, location] = values;
      const key = tableKey(namespace, name);
      if (
        catalogName !== 'main' ||
        this.fault === 'update-conflict' ||
        pointers.get(key) !== expected
      ) {
        return { rows: [], rowCount: 0 };
      }
      this.previous.set(key, expected);
      pointers.set(key, location);
      return { rows: [], rowCount: 1 };
    }
    if (sql.startsWith('UPDATE iceberg_tables SET metadata_location')) {
      if (this.fault === 'update-conflict') {
        return { rows: [], rowCount: 0 };
      }
      const [, namespaces, names, expected, locations] = values;
      let rowCount = 0;
      for (const [index, namespace] of namespaces.entries()) {
        const key = tableKey(namespace, names[index]);
        if (pointers.get(key) !== expected[index]) {
          continue;
        }
        this.previous.set(key, expected[index]);
        pointers.set(key, locations[index]);
        rowCount++;
      }
      return { rows: [], rowCount };
    }
    return { rows: [], rowCount: null };
  }
}

class TestTransactions extends PostgreSQLCatalogTableTransactions {
  constructor(pool, warehouse) {
    super(pool, 'main', warehouse, false, true);
    this.locationWrites = [];
    this.cleanupReferences = [];
    this.cleanupChanges = [];
  }

  async validateTablePathsAgainstCatalog() {
    return new Set();
  }

  async writeTableLocation(...args) {
    this.locationWrites.push(args);
  }

  async assertCleanupReferences(_client, locations, state) {
    this.cleanupReferences.push({ locations, state });
  }

  async enqueueMetadataCleanup(_client, changes) {
    this.cleanupChanges.push(changes);
  }
}

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-pg-transaction-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const warehouse = join(root, 'warehouse');
  const table = await LocalTable.create(
    join(warehouse, 'events', 'records'),
    schema,
    {
      formatVersion: 2,
      properties: {
        'commit.status-check.num-retries': '0',
        'commit.status-check.min-wait-ms': '0',
        'commit.status-check.max-wait-ms': '0',
        'commit.status-check.total-timeout-ms': '5000',
      },
    },
  );
  const pool = new FakePostgres(new Map([
    [tableKey('events', 'records'), table.metadataLocation],
  ]));
  return {
    table,
    warehouse,
    pool,
    catalog: new TestTransactions(pool, warehouse),
  };
}

test('publishes staged metadata with a compare-and-swap pointer update', async (
  t,
) => {
  const { table, pool, catalog } = await fixture(t);
  const result = await catalog.transaction([id], async (transaction) => {
    await transaction.table(id).updateProperties({ batch: 'ready' });
  });
  const pointer = pool.pointers.get(tableKey('events', 'records'));

  assert.equal(result[0].metadata.properties.batch, 'ready');
  assert.notEqual(pointer, table.metadataLocation);
  assert.match(pointer, /metadata\/.*metadata\.json$/);
  assert.ok(pool.calls.includes('BEGIN'));
  assert.ok(pool.calls.includes('COMMIT'));
  assert.ok(pool.calls.some((sql) =>
    sql.startsWith('UPDATE iceberg_tables SET metadata_location')));
  assert.equal(catalog.locationWrites.length, 1);
  assert.equal(pool.lastConnectionDestroyed, false);
});

test('loads transaction tables from ordered and validated pointers', async (
  t,
) => {
  const { table, catalog } = await fixture(t);
  const keys = [
    ['main', 'events', 'records'],
    ['main', 'events', 'history'],
  ];
  let statement;
  const db = {
    async query(sql) {
      statement = sql;
      return {
        rows: [
          { position: '1', metadata_location: 'file:///history.json' },
          { position: '0', metadata_location: table.metadataLocation },
        ],
      };
    },
  };
  assert.deepEqual(await catalog.transactionLocations(db, keys, true), [
    table.metadataLocation,
    'file:///history.json',
  ]);
  assert.match(statement, /FOR UPDATE OF iceberg_tables/);
  assert.deepEqual(await catalog.transactionLocations(db, [], true), []);

  await assert.rejects(
    catalog.transactionLocations({
      async query() {
        return { rows: [{ position: 0, metadata_location: '' }] };
      },
    }, keys),
    { icebergCode: 'INVALID_METADATA' },
  );
  await assert.rejects(
    catalog.transactionLocations({
      async query() {
        return { rows: [{ position: 2, metadata_location: 'file:///bad' }] };
      },
    }, keys),
    { icebergCode: 'INTERNAL_ERROR' },
  );
  await assert.rejects(
    catalog.loadTransactionTables([{
      key: ['main', 'missing', 'records'],
      store: {},
    }]),
    { icebergCode: 'CATALOG_NOT_FOUND' },
  );

  const loaded = await catalog.loadTable(id);
  assert.equal(loaded.metadataLocation, table.metadataLocation);
});

test('updates multiple PostgreSQL table pointers in one transaction', async (
  t,
) => {
  const { table, warehouse, pool, catalog } = await fixture(t);
  const historyId = { namespace: ['events'], name: 'history' };
  const history = await LocalTable.create(
    join(warehouse, 'events', 'history'),
    schema,
    { formatVersion: 2 },
  );
  pool.pointers.set(tableKey('events', 'history'), history.metadataLocation);

  const updated = await catalog.transaction([id, historyId], async (tx) => {
    await tx.table(id).updateProperties({ batch: 'records' });
    await tx.table(historyId).updateProperties({ batch: 'history' });
  });

  assert.deepEqual(updated.map(({ metadata }) => metadata.properties.batch), [
    'records',
    'history',
  ]);
  assert.notEqual(pool.pointers.get(tableKey('events', 'records')),
    table.metadataLocation);
  assert.notEqual(pool.pointers.get(tableKey('events', 'history')),
    history.metadataLocation);
  assert.equal(pool.previous.get(tableKey('events', 'records')),
    table.metadataLocation);
  assert.equal(pool.previous.get(tableKey('events', 'history')),
    history.metadataLocation);
});

test('commits individual metadata through a catalog pointer compare-and-swap', async (
  t,
) => {
  const { table, pool, catalog } = await fixture(t);
  const proposed = {
    ...table.metadata,
    properties: { ...table.metadata.properties, batch: 'direct' },
  };
  const committed = await catalog.commitTableMetadata(
    id,
    table.metadataLocation,
    proposed,
  );

  assert.equal(committed.metadata.properties.batch, 'direct');
  assert.notEqual(committed.metadataLocation, table.metadataLocation);
  assert.equal(pool.pointers.get(tableKey('events', 'records')),
    committed.metadataLocation);
  assert.equal(pool.previous.get(tableKey('events', 'records')),
    table.metadataLocation);
});

test('commits metadata changes through a PostgreSQL metadata transaction', async (
  t,
) => {
  const { table, pool, catalog } = await fixture(t);
  const metadata = structuredClone(table.metadata);
  metadata.properties = {
    ...metadata.properties,
    owner: 'metadata-transaction',
  };

  await catalog.commitTableMetadataTransaction([{
    identifier: id,
    expectedMetadataLocation: table.metadataLocation,
    metadata,
  }]);

  const committed = await catalog.loadTable(id);
  assert.equal(committed.metadataVersion, 0);
  assert.equal(committed.metadata.properties.owner, 'metadata-transaction');
  assert.equal(pool.pointers.get(tableKey('events', 'records')),
    committed.metadataLocation);
  assert.equal(pool.previous.get(tableKey('events', 'records')),
    table.metadataLocation);
});

test('checks PostgreSQL metadata pointers without publishing updates', async (
  t,
) => {
  const { table, pool, catalog } = await fixture(t);

  await catalog.commitTableMetadataTransaction([{
    identifier: id,
    expectedMetadataLocation: table.metadataLocation,
  }]);
  assert.equal(pool.pointers.get(tableKey('events', 'records')),
    table.metadataLocation);
  assert.ok(pool.calls.some((sql) =>
    sql.includes('FOR UPDATE OF iceberg_tables')));
  assert.equal(pool.calls.some((sql) =>
    sql.startsWith('UPDATE iceberg_tables SET metadata_location')), false);

  pool.pointers.set(tableKey('events', 'records'), 'file:///changed.json');
  await assert.rejects(
    catalog.commitTableMetadataTransaction([{
      identifier: id,
      expectedMetadataLocation: table.metadataLocation,
    }]),
    /metadata changed during the PostgreSQL transaction/i,
  );
});

test('publishes managed metadata commits with cleanup references', async (t) => {
  const { table, pool, catalog } = await fixture(t);
  catalog.managesMetadataCleanup = true;
  const proposed = {
    ...table.metadata,
    properties: {
      ...table.metadata.properties,
      'write.metadata.delete-after-commit.enabled': 'true',
      batch: 'managed',
    },
  };

  const committed = await catalog.commitTableMetadata(
    id,
    table.metadataLocation,
    proposed,
  );

  assert.equal(committed.metadata.properties.batch, 'managed');
  assert.equal(catalog.cleanupReferences.length, 1);
  assert.deepEqual(catalog.cleanupReferences[0].locations, [
    committed.metadataLocation,
    table.metadataLocation,
  ]);
  assert.equal(catalog.cleanupChanges.length, 1);
  assert.equal(catalog.cleanupChanges[0][0].before.location,
    table.metadata.location);
  assert.ok(pool.calls.includes(
    'LOCK TABLE iceberg_tables IN ROW EXCLUSIVE MODE',
  ));
});

test('returns unchanged tables without staging a new metadata pointer', async (
  t,
) => {
  const { table, pool, catalog } = await fixture(t);
  const [unchanged] = await catalog.transaction([id], () => undefined);

  assert.equal(unchanged.metadataLocation, table.metadataLocation);
  assert.equal(pool.pointers.get(tableKey('events', 'records')),
    table.metadataLocation);
  assert.ok(!pool.calls.some((sql) =>
    sql.startsWith('UPDATE iceberg_tables SET metadata_location')));
});

test(
  'rejects stale compare-and-swap pointers and rolls back the transaction',
  async (t) => {
  const { table, pool, catalog } = await fixture(t);
  pool.fault = 'update-conflict';

  await assert.rejects(
    catalog.transaction([id], async (transaction) => {
      await transaction.table(id).updateProperties({ batch: 'stale' });
    }),
    { icebergCode: 'COMMIT_CONFLICT' },
  );
  assert.equal(pool.pointers.get(tableKey('events', 'records')),
    table.metadataLocation);
  assert.ok(pool.calls.includes('ROLLBACK'));
  },
);

test('confirms a commit after the connection loses its COMMIT reply', async (
  t,
) => {
  const { pool, catalog } = await fixture(t);
  pool.fault = 'commit-reply';

  const [committed] = await catalog.transaction([id], async (transaction) => {
    await transaction.table(id).updateProperties({ batch: 'confirmed' });
  });

  assert.equal(committed.metadata.properties.batch, 'confirmed');
  assert.notEqual(pool.pointers.get(tableKey('events', 'records')), undefined);
  assert.equal(pool.lastConnectionDestroyed, true);
});

test(
  'reports an unconfirmed commit outcome and preserves staged metadata',
  async (t) => {
  const { table, pool, catalog } = await fixture(t);
  pool.fault = 'commit-before-persist';

  await assert.rejects(
    catalog.transaction([id], async (transaction) => {
      await transaction.table(id).updateProperties({ batch: 'unknown' });
    }),
    { icebergCode: 'COMMIT_STATE_UNKNOWN' },
  );
  assert.equal(pool.pointers.get(tableKey('events', 'records')),
    table.metadataLocation);
  assert.equal(pool.lastConnectionDestroyed, true);
  },
);
