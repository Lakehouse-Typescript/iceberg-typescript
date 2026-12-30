import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { PostgreSQLCatalogLocationIndex } from
  '../../../dist/catalog/sql/postgres/locations/index.js';

const warehouse = 's3://warehouse/';
const key = ['main', 'events', 'current'];
const schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

function tableMetadata(location) {
  return buildInitialMetadata(location, schema, {
    formatVersion: 2,
    now: 1,
  }).metadata;
}

function database({
  matchingReservations = [],
  reservations = [],
  dirty = [],
  existing = [],
  current = [],
  deleted = [],
} = {}) {
  const calls = [];
  const pool = {
    async query(sql, values = []) {
      calls.push({ sql, values });
      if (sql.includes('deleted_pointer AS (DELETE FROM iceberg_tables')) {
        return { rows: deleted };
      }
      if (sql.includes('candidate_keys AS (')) {
        return {
          rows: dirty.length ? [{ unverified: true }] : existing,
        };
      }
      if (sql.includes('iceberg_catalog_table_location_dirty AS dirty')) {
        return { rows: dirty };
      }
      if (sql.includes('FROM iceberg_catalog_table_locations WHERE NOT')) {
        return { rows: existing };
      }
      if (sql.includes('FROM iceberg_catalog_table_locations WHERE')) {
        return { rows: current };
      }
      if (
        sql.includes('iceberg_catalog_table_location_reservations WHERE') &&
        sql.includes('expires_at_ms > $4 FOR UPDATE')
      ) {
        return { rows: matchingReservations };
      }
      if (
        sql.includes('iceberg_catalog_table_location_reservations WHERE') &&
        sql.includes('expires_at_ms > $1 AND NOT')
      ) {
        return { rows: reservations };
      }
      return { rows: [] };
    },
  };
  return { pool, calls };
}

class TestLocationIndex extends PostgreSQLCatalogLocationIndex {
  constructor(pool, io, root = warehouse, typedRecords = false) {
    super(pool, 'main', root, false, typedRecords, io);
  }

  write(metadataLocation, tableLocation, options = {}) {
    return this.writeTableLocation(
      this.pool,
      key,
      metadataLocation,
      tableLocation,
      options.allowDirty,
      options.requireReservation,
      options.isNewTable,
      options.allowedDirtyKeys,
      Object.hasOwn(options, 'tableUuid')
        ? options.tableUuid
        : 'current-table',
    );
  }

  remove(objectKey = key, pointer) {
    return this.deleteTableLocation(this.pool, objectKey, pointer);
  }

  shared(tableUuid, row) {
    return this.isSharedTableLocation(key, tableUuid, row);
  }
}

function index(options = {}) {
  const { pool, calls } = database(options);
  const io = options.io ?? {
    async read() {
      throw new Error('unexpected metadata read');
    },
  };
  return {
    value: new TestLocationIndex(
      pool, io, options.warehouse, options.typedRecords,
    ),
    calls,
  };
}

test('writes the location index and hashed prefix rows for a new location',
  async () => {
    const { value, calls } = index();
    const metadataLocation =
      's3://warehouse/events/current-metadata/v1.json';
    const tableLocation = 's3://warehouse/events/current/';

    await value.write(metadataLocation, tableLocation);

    assert.ok(calls.some(({ sql }) =>
      sql.includes('INSERT INTO iceberg_catalog_table_locations')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('INSERT INTO iceberg_catalog_table_location_prefixes')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('INSERT INTO iceberg_catalog_table_metadata_prefixes')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('DELETE FROM iceberg_catalog_table_location_dirty')
    ));
    assert.ok(calls.some(({ sql }) => sql.includes('pg_advisory_xact_lock')));
  });

test('locks separately located metadata and resolves UUIDs from metadata',
  async () => {
    const tableLocation = 's3://warehouse/events/current/';
    const metadataLocation = 's3://warehouse/events/current-metadata/v1.json';
    const state = tableMetadata(tableLocation);
    const io = {
      async read(location) {
        assert.equal(location, metadataLocation);
        return new TextEncoder().encode(stringifyIcebergJson(state));
      },
    };
    const { value, calls } = index({ io });

    await value.write(
      metadataLocation, tableLocation, { tableUuid: undefined },
    );

    const lock = calls.find(({ sql }) => sql.includes('pg_advisory_xact_lock'));
    assert.ok(lock.values.some((prefix) => prefix.endsWith('/current')));
    assert.ok(lock.values.some((prefix) =>
      prefix.endsWith('/current-metadata/v1.json')
    ));
    assert.equal(calls.some(({ sql }) =>
      sql.includes('INSERT INTO iceberg_catalog_table_locations')
    ), true);
  });

test(
  'keeps unchanged prefixes and clears an accepted reservation',
  async () => {
  const metadataLocation = 's3://warehouse/events/current/metadata/v1.json';
  const tableLocation = 's3://warehouse/events/current/';
  const { value, calls } = index({
    matchingReservations: [{ table_location: tableLocation }],
    current: [{
      metadata_location: metadataLocation,
      table_location: tableLocation,
    }],
  });

  await value.write(metadataLocation, tableLocation, {
    requireReservation: true,
  });

  assert.equal(calls.filter(({ sql }) =>
    sql.includes('DELETE FROM iceberg_catalog_table_location_prefixes WHERE')
  ).length, 0);
  assert.equal(calls.filter(({ sql }) =>
    sql.includes('INSERT INTO iceberg_catalog_table_location_prefixes')
  ).length, 0);
  assert.ok(calls.some(({ sql }) =>
    sql.includes('DELETE FROM iceberg_catalog_table_location_reservations')
  ));
});

test(
  'rejects invalid roots, dirty indexes, and missing reservations',
  async () => {
  const invalidRoot = index();
  await assert.rejects(
    invalidRoot.value.write(
      's3://outside/table/metadata.json',
      's3://outside/table/',
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const dirty = index({ dirty: [{ '?column?': 1 }] });
  await assert.rejects(
    dirty.value.write(
      's3://warehouse/events/current/metadata.json',
      's3://warehouse/events/current/',
    ),
    { icebergCode: 'INVALID_OPERATION' },
  );

  const missingReservation = index();
  await assert.rejects(
    missingReservation.value.write(
      's3://warehouse/events/current/metadata.json',
      's3://warehouse/events/current/',
      { requireReservation: true },
    ),
    { icebergCode: 'COMMIT_CONFLICT' },
  );

  const staged = index({
    matchingReservations: [{
      table_location: 's3://warehouse/events/current/',
    }],
  });
  await assert.rejects(
    staged.value.write(
      's3://warehouse/events/current/metadata/v1.json',
      's3://warehouse/events/current/',
      { isNewTable: true },
    ),
    { icebergCode: 'CATALOG_ALREADY_EXISTS' },
  );
});

test('rejects overlapping indexed and reserved locations', async () => {
  const indexed = index({
    existing: [{
      catalog_name: 'main',
      table_namespace: 'events',
      table_name: 'owner',
      metadata_location: 's3://warehouse/events/owner/metadata.json',
      table_location: 's3://warehouse/events/owner/',
    }],
  });
  await assert.rejects(
    indexed.value.write(
      's3://warehouse/events/owner/child/metadata.json',
      's3://warehouse/events/owner/child/',
    ),
    { icebergCode: 'CATALOG_ALREADY_EXISTS' },
  );

  const reserved = index({
    reservations: [{ table_location: 's3://warehouse/events/owner/' }],
  });
  await assert.rejects(
    reserved.value.write(
      's3://warehouse/events/owner/child/metadata.json',
      's3://warehouse/events/owner/child/',
    ),
    { icebergCode: 'CATALOG_ALREADY_EXISTS' },
  );
});

test('scans all locations for unsupported schemes and allowed dirty keys',
  async () => {
    const unsupported = index({
      warehouse: 'abfss://container@account.dfs.core.windows.net/',
      existing: [{
        catalog_name: 'main',
        table_namespace: 'events',
        table_name: 'owner',
        table_location: 'abfss://container@account.dfs.core.windows.net/owner/',
      }],
    });
    await assert.rejects(
      unsupported.value.write(
        'abfss://container@account.dfs.core.windows.net/owner/child/meta.json',
        'abfss://container@account.dfs.core.windows.net/owner/child/',
      ),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );

    const allowed = index({ dirty: [] });
    await allowed.value.write(
      's3://warehouse/events/current/metadata.json',
      's3://warehouse/events/current/',
      { allowedDirtyKeys: [['main', 'events', 'stale']] },
    );
    const dirtyQuery = allowed.calls.find(({ sql }) =>
      sql.includes('iceberg_catalog_table_location_dirty AS dirty')
    );
    assert.match(dirtyQuery.sql, /dirty\.catalog_name = \$4/);
    assert.equal(dirtyQuery.values[3], 'main');

    const typed = index({
      typedRecords: true,
      io: {
        async read() {
          return new TextEncoder().encode(stringifyIcebergJson(
            tableMetadata('s3://warehouse/events/current/'),
          ));
        },
      },
    });
    await typed.value.write(
      's3://warehouse/events/current/metadata.json',
      's3://warehouse/events/current/',
      { tableUuid: undefined },
    );
    const typedDirtyQuery = typed.calls.find(({ sql }) =>
      sql.includes('iceberg_catalog_table_location_dirty AS dirty')
    );
    assert.match(typedDirtyQuery.sql, /iceberg_type = 'TABLE'/);

    const typedDirty = index({
      typedRecords: true,
      dirty: [{ '?column?': 1 }],
      io: typed.value.io,
    });
    await assert.rejects(typedDirty.value.write(
      's3://warehouse/events/current/metadata.json',
      's3://warehouse/events/current/',
      { tableUuid: undefined },
    ), { icebergCode: 'INVALID_OPERATION' });
  });

test('recognizes shared UUID aliases and handles unreadable alias metadata',
  async () => {
    const metadataLocation = 's3://warehouse/shared/metadata.json';
    const sharedMetadata = tableMetadata('s3://warehouse/shared/');
    const io = {
      async read(location) {
        assert.equal(location, metadataLocation);
        return new TextEncoder().encode(stringifyIcebergJson(sharedMetadata));
      },
    };
    const { value } = index({ io });
    const row = {
      catalog_name: 'other',
      table_namespace: 'events',
      table_name: 'current',
      metadata_location: metadataLocation,
    };

    assert.equal(await value.shared(sharedMetadata['table-uuid'], row), true);
    assert.equal(await value.shared('different-uuid', row), false);
    assert.equal(await value.shared(sharedMetadata['table-uuid'], {
      ...row,
      table_name: 'other',
    }), false);
    const unreadable = index({
      io: { async read() { throw new Error('missing metadata'); } },
    });
    assert.equal(
      await unreadable.value.shared(sharedMetadata['table-uuid'], row),
      false,
    );

    const alias = index({
      io,
      tableUuid: sharedMetadata['table-uuid'],
      existing: [{
        catalog_name: 'other',
        table_namespace: 'events',
        table_name: 'current',
        metadata_location: metadataLocation,
        table_location: sharedMetadata.location,
      }],
    });
    await alias.value.write(
      metadataLocation,
      sharedMetadata.location,
      { tableUuid: sharedMetadata['table-uuid'] },
    );
  });

test('deletes the table location and all supporting index rows', async () => {
  const { value, calls } = index();

  await value.remove();

  assert.match(calls[0].sql, /deleted_metadata_prefixes AS/);
  assert.match(calls[0].sql, /deleted_location_prefixes AS/);
  assert.match(calls[0].sql, /deleted_dirty_locations AS/);
  assert.deepEqual(calls[0].values, key);

  const expected = 's3://warehouse/events/current/metadata/v1.json';
  const removed = index({ deleted: [{ pointer_deleted: true, deleted: 3 }] });
  assert.equal(await removed.value.remove(key, {
    expectedMetadataLocation: expected,
  }), true);
  assert.ok(removed.calls[0].sql.includes('metadata_location = $4'));
  assert.deepEqual(removed.calls[0].values, [...key, expected]);

  const stale = index({ deleted: [{ pointer_deleted: false, deleted: 0 }] });
  assert.equal(await stale.value.remove(key, {}), false);
  assert.equal(stale.calls[0].values.length, key.length);
});
