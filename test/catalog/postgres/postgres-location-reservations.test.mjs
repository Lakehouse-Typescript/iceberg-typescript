import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { PostgreSQLCatalogLocationReservations } from
  '../../../dist/catalog/sql/postgres/locations/reservations.js';

const warehouse = 's3://warehouse/';
const tableLocation = 's3://warehouse/events/records/';
const id = { namespace: ['events'], name: 'records' };
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const metadata = buildInitialMetadata(tableLocation, schema, {
  formatVersion: 2,
  now: 1,
}).metadata;
const metadataJson = stringifyIcebergJson(metadata);

function database(respond = () => undefined) {
  const calls = [];
  const query = async (sql, values = []) => {
    calls.push({ sql, values });
    return await respond(sql, values) ?? { rows: [], rowCount: 1 };
  };
  return {
    calls,
    pool: {
      query,
      async connect() {
        return { query, release() {} };
      },
    },
  };
}

function catalog(respond, strictNamespaces = false) {
  const db = database(respond);
  const value = new PostgreSQLCatalogLocationReservations(
    db.pool, 'main', warehouse, strictNamespaces, true,
  );
  return { ...db, value };
}

test('reserves, loads, and releases staged table locations', async () => {
  const value = catalog(async (sql) => {
    if (sql.startsWith('SELECT metadata_json')) {
      return { rows: [{ metadata_json: metadataJson }] };
    }
  });
  await value.value.reserveTableLocation(id, metadata);
  const staged = await value.value.loadStagedTableMetadata(id);
  assert.deepEqual(staged, metadata);
  await value.value.releaseTableLocationReservation(id, tableLocation);

  assert.ok(value.calls.some(({ sql }) => sql === 'BEGIN'));
  assert.ok(value.calls.some(({ sql }) => sql === 'COMMIT'));
  assert.ok(value.calls.some(({ sql }) =>
    sql.startsWith('INSERT INTO iceberg_catalog_table_location_reservations')
  ));
  assert.ok(value.calls.some(({ sql }) =>
    sql.startsWith('DELETE FROM iceberg_catalog_table_location_reservations')
  ));
  assert.ok(value.calls.some(({ sql }) =>
    sql.startsWith('WITH location_lock_')
  ));
});

test('rejects table-location conflicts, unverified indexes, and bad roots',
  async () => {
    const cases = [
      {
        name: 'existing object',
        sql: 'SELECT 1 FROM iceberg_tables WHERE',
        rows: [{ '?column?': 1 }],
        code: 'CATALOG_ALREADY_EXISTS',
      },
      {
        name: 'pending reservation',
        sql: 'SELECT 1 FROM iceberg_catalog_table_location_reservations WHERE',
        rows: [{ '?column?': 1 }],
        code: 'CATALOG_ALREADY_EXISTS',
      },
      {
        name: 'dirty location index',
        sql: 'SELECT 1 FROM iceberg_catalog_table_location_dirty AS dirty',
        rows: [{ '?column?': 1 }],
        code: 'INVALID_OPERATION',
      },
      {
        name: 'overlapping existing location',
        sql: 'SELECT table_location FROM iceberg_catalog_table_locations',
        rows: [{ table_location: 's3://warehouse/events/' }],
        code: 'CATALOG_ALREADY_EXISTS',
      },
      {
        name: 'malformed existing location',
        sql: 'SELECT table_location FROM iceberg_catalog_table_locations',
        rows: [{ table_location: 42 }],
        code: 'CATALOG_ALREADY_EXISTS',
      },
      {
        name: 'overlapping pending location',
        sql: 'SELECT table_location FROM ' +
          'iceberg_catalog_table_location_reservations',
        rows: [{ table_location: 's3://warehouse/events/records/child/' }],
        code: 'CATALOG_ALREADY_EXISTS',
      },
    ];
    for (const item of cases) {
      const value = catalog(async (sql) =>
        sql.startsWith(item.sql) ? { rows: item.rows } : undefined
      );
      await assert.rejects(
        value.value.reserveTableLocation(id, metadata),
        { icebergCode: item.code },
        item.name,
      );
    }

    const outside = catalog();
    await assert.rejects(
      outside.value.reserveTableLocation(id, {
        ...metadata,
        location: 's3://other/events/records/',
      }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    assert.deepEqual(outside.calls, []);
  },
);

test('requires strict namespaces and validates stored staged metadata',
  async () => {
    const strict = catalog(undefined, true);
    await assert.rejects(
      strict.value.reserveTableLocation(id, metadata),
      { icebergCode: 'CATALOG_NOT_FOUND' },
    );

    assert.equal(await catalog(async () => ({ rows: [] }))
      .value.loadStagedTableMetadata(id), undefined);
    for (const metadataJson of [42, '{']) {
      const value = catalog(async () => ({
        rows: [{ metadata_json: metadataJson }],
      }));
      await assert.rejects(
        value.value.loadStagedTableMetadata(id),
        { icebergCode: 'INVALID_METADATA' },
      );
    }
  },
);
