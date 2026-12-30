import assert from 'node:assert/strict';
import { test } from 'node:test';
import { initializePostgreSQLCatalogSchema } from
  '../../../dist/catalog/sql/postgres/catalog/schema.js';
import { tableLocationPrefixHashes } from
  '../../../dist/catalog/sql/locations/location.js';

function database({
  ready = false,
  typedRecords = false,
  functionRelation = true,
  cleanupManaged = false,
  locationVersion = 0,
  locationRows = [],
  metadataRows = [],
  deletedLocationRows = [],
  missingLocations = [],
  deletedRows = [],
  locationTriggers = [],
  maintenanceTriggers = [],
  changeEventTriggers = [],
} = {}) {
  const calls = [];
  let cleanupCreated = false;
  const query = async (sql, values = []) => {
    calls.push({ sql, values });
    if (sql.includes('SELECT existing.relnamespace')) {
      return { rows: [{ managed: cleanupManaged || cleanupCreated }] };
    }
    if (sql.includes('SELECT quote_ident(ns.nspname) AS schema')) {
      return { rows: [{ schema: 'public' }] };
    }
    if (sql.includes("to_regclass('iceberg_tables')")) {
      return { rows: [{ ready }] };
    }
    if (sql.includes('pg_attribute')) {
      return { rows: typedRecords ? [{ '?column?': 1 }] : [] };
    }
    if (sql.includes('SELECT to_regclass($1) IS NOT NULL AS ready')) {
      return { rows: [{ ready: functionRelation }] };
    }
    if (sql.includes(
      'SELECT version FROM iceberg_catalog_table_location_prefix_versions'
    )) {
      return {
        rows: locationVersion === undefined
          ? []
          : [{ version: locationVersion }],
      };
    }
    if (sql.includes(
      'SELECT table_namespace, table_name, table_location FROM ' +
        'iceberg_catalog_deleted_tabulars'
    )) {
      return { rows: deletedLocationRows };
    }
    if (sql.includes('SELECT table_namespace, table_name, table_location')) {
      return { rows: locationRows };
    }
    if (sql.includes('SELECT table_namespace, table_name, metadata_location')) {
      return { rows: metadataRows };
    }
    if (sql.includes('FROM iceberg_tables AS t LEFT JOIN')) {
      return { rows: missingLocations };
    }
    if (sql.includes('SELECT tgname FROM pg_trigger')) {
      if (
        Array.isArray(values[1]) &&
        values[1].includes('iceberg_catalog_table_location_insert')
      ) {
        return { rows: locationTriggers.map((tgname) => ({ tgname })) };
      }
      if (
        Array.isArray(values[1]) &&
        values[1].includes('iceberg_catalog_maintenance_table_change')
      ) {
        return { rows: maintenanceTriggers.map((tgname) => ({ tgname })) };
      }
      return { rows: changeEventTriggers.map((tgname) => ({ tgname })) };
    }
    if (sql.includes('SELECT deleted.deleted_id')) {
      return { rows: deletedRows };
    }
    if (
      sql.includes('CREATE TABLE IF NOT EXISTS') &&
      sql.includes('iceberg_metadata_cleanup')
    ) {
      cleanupCreated = true;
    }
    return { rows: [], rowCount: null };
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

test('creates catalog tables and backfills versioned location indexes',
  async () => {
    const { pool, calls } = database({
      typedRecords: true,
      functionRelation: false,
      locationRows: [
        {
          table_namespace: 'events',
          table_name: 'valid',
          table_location: 's3://warehouse/events/valid/',
        },
        {
          table_namespace: 'events',
          table_name: 'missing',
          table_location: null,
        },
      ],
      metadataRows: [
        {
          table_namespace: 'events',
          table_name: 'valid',
          metadata_location: 's3://warehouse/events/valid/metadata/v1.json',
        },
        { table_namespace: null, table_name: 'bad', metadata_location: null },
      ],
      missingLocations: [{ table_namespace: 'events', table_name: 'dirty' }],
    });

    const state = await initializePostgreSQLCatalogSchema(pool, 'main', {
      remoteMetadataCleanup: 'managed',
    });

    assert.deepEqual(state, {
      typedRecords: true,
      managesMetadataCleanup: true,
      automaticallyDrainsMetadataCleanup: false,
    });
    assert.ok(calls.some(({ sql }) =>
      sql.includes('CREATE TABLE IF NOT EXISTS iceberg_tables')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes(
        'CREATE TABLE IF NOT EXISTS iceberg_catalog_deleted_tabulars'
      )
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('INSERT INTO iceberg_catalog_table_location_prefixes')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('INSERT INTO iceberg_catalog_table_metadata_prefixes')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('INSERT INTO iceberg_catalog_table_location_dirty')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('iceberg_tables_catalog_views')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('CREATE TRIGGER iceberg_catalog_table_location_insert')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('iceberg_catalog_change_events_trg')
    ));
    assert.ok(calls.some(({ sql }) =>
      sql.includes('CREATE TABLE IF NOT EXISTS') &&
      sql.includes('iceberg_metadata_cleanup')
    ));
  });

test('leaves a current prefix index unchanged on read-only initialization',
  async () => {
    const existingTriggers = [
      'iceberg_catalog_table_location_insert',
      'iceberg_catalog_table_location_update',
      'iceberg_catalog_table_location_delete',
    ];
    const { pool, calls } = database({
      ready: true,
      typedRecords: false,
      functionRelation: false,
      cleanupManaged: true,
      locationVersion: 7,
      locationTriggers: existingTriggers,
      maintenanceTriggers: [
        'iceberg_catalog_maintenance_table_change',
        'iceberg_catalog_maintenance_table_delete',
        'iceberg_catalog_maintenance_policy_change',
      ],
      changeEventTriggers: ['iceberg_catalog_change_events_trg'],
    });

    const state = await initializePostgreSQLCatalogSchema(pool, 'main', {
      initialize: false,
      remoteMetadataCleanup: 'managed',
    });

    assert.deepEqual(state, {
      typedRecords: false,
      managesMetadataCleanup: true,
      automaticallyDrainsMetadataCleanup: false,
    });
    assert.equal(calls.some(({ sql }) =>
      sql.includes('SELECT table_namespace, table_name, table_location')
    ), false);
    assert.equal(calls.some(({ sql }) =>
      sql.includes('CREATE TRIGGER iceberg_catalog_table_location_')
    ), false);
    assert.equal(calls.some(({ sql }) =>
      sql.includes('iceberg_tables_catalog_views')
    ), false);
  });

test('backfills deleted table location prefixes for schema version 7',
  async () => {
    const location = 's3://warehouse/events/retired/';
    const { pool, calls } = database({
      ready: true,
      functionRelation: false,
      cleanupManaged: true,
      locationVersion: 6,
      deletedLocationRows: [{
        table_namespace: 'events',
        table_name: 'retired',
        table_location: location,
      }],
    });

    await initializePostgreSQLCatalogSchema(pool, 'main', {
      remoteMetadataCleanup: 'managed',
    });

    const migration = calls.find(({ sql }) =>
      sql.includes('INSERT INTO iceberg_catalog_table_location_prefixes') &&
      sql.includes('FROM unnest($2::text[]')
    );
    const prefixes = tableLocationPrefixHashes(location);
    assert.ok(migration);
    assert.deepEqual(migration.values.slice(1), [
      prefixes.map(() => 'events'),
      prefixes.map(() => 'retired'),
      prefixes.map(({ hash }) => hash),
      prefixes.map(({ isRoot }) => isRoot),
    ]);
    assert.ok(calls.some(({ sql }) =>
      sql.includes('VALUES ($1, 7) ON CONFLICT')
    ));
  });

test('automatically enables cleanup when storage supports safe listings',
  async () => {
    const { pool, calls } = database({ ready: true });
    const fileIO = {
      async *listFiles() {},
      async deleteFileIfUnchanged() { return true; },
    };

    const state = await initializePostgreSQLCatalogSchema(pool, 'main', {
      fileIO,
    });

    assert.deepEqual(state, {
      typedRecords: false,
      managesMetadataCleanup: true,
      automaticallyDrainsMetadataCleanup: true,
    });
    assert.ok(calls.some(({ sql }) =>
      sql.includes('CREATE TABLE IF NOT EXISTS') &&
      sql.includes('iceberg_metadata_cleanup')
    ));
  });

test('rejects missing JDBC tables or a required managed cleanup queue',
  async () => {
    const missing = database({ ready: false });
    await assert.rejects(
      initializePostgreSQLCatalogSchema(missing.pool, 'main', {
        initialize: false,
      }),
      { icebergCode: 'INVALID_OPERATION' },
    );

    const cleanup = database({
      ready: true,
      cleanupManaged: false,
      locationVersion: 4,
    });
    await assert.rejects(
      initializePostgreSQLCatalogSchema(cleanup.pool, 'main', {
        initialize: false,
        remoteMetadataCleanup: 'managed',
      }),
      { icebergCode: 'INVALID_OPERATION' },
    );
  });
