import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { PostgreSQLCatalogDeletedTabulars, hasSharedPurgeMetadata } from
  '../../../dist/catalog/sql/postgres/tables/deleted-tabulars.js';

const warehouse = 's3://warehouse/';
const id = { namespace: ['events', 'daily'], name: 'records' };
const deletedId = '11111111-2222-4333-8444-aabbeeffeedd';
const schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

function tableMetadata(location = 's3://warehouse/events/daily/records/') {
  return buildInitialMetadata(location, schema, {
    formatVersion: 2,
    now: 1,
  }).metadata;
}

function deletedRow(options = {}) {
  const metadataLocation = options.metadataLocation ??
    's3://warehouse/events/daily/records/metadata/v1.json';
  return {
    deleted_id: deletedId,
    namespace_json: JSON.stringify(id.namespace),
    table_name: id.name,
    object_type: options.type ?? 'TABLE',
    metadata_location: metadataLocation,
    table_location: options.location ?? 's3://warehouse/events/daily/records/',
    previous_metadata_location: options.previousMetadataLocation ?? null,
    deleted_at_ms: options.deletedAt ?? 1,
    expires_at_ms: options.expiresAt ?? Date.now() + 60_000,
    purge_started: options.purgeStarted ?? false,
  };
}

function database(respond = () => undefined) {
  const calls = [];
  const query = async (sql, values = []) => {
    calls.push({ sql, values });
    return await respond(sql, values) ?? { rows: [], rowCount: null };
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

class TestDeletedTabulars extends PostgreSQLCatalogDeletedTabulars {
  constructor(pool, io) {
    super(pool, 'main', warehouse, false, true, io);
    this.namespaceChanges = [];
    this.locationWrites = [];
    this.viewSupportChecks = 0;
  }

  changeNamespace(namespaces, work) {
    this.namespaceChanges.push(namespaces);
    return work(this.pool);
  }

  async requireViewSupport() {
    this.viewSupportChecks += 1;
  }

  async writeTableLocation(...args) {
    this.locationWrites.push(args);
  }

  async assertNoOverlappingReservedLocations() {}
}

function catalog(respond, io = {
  async read() {
    throw new Error('unexpected read');
  },
}) {
  const { pool, calls } = database(respond);
  return { value: new TestDeletedTabulars(pool, io), calls };
}

function serialized(metadata) {
  return new TextEncoder().encode(stringifyIcebergJson(metadata));
}

test('soft deletes tables and views with their metadata pointers', async () => {
  const { value, calls } = catalog(async (sql) => {
    if (sql.startsWith('DELETE FROM iceberg_tables')) {
      return {
        rows: [{
          metadata_location: 's3://warehouse/events/daily/records/meta.json',
          previous_metadata_location: 's3://warehouse/events/daily/old.json',
        }],
        rowCount: 1,
      };
    }
    if (sql.startsWith('INSERT INTO iceberg_catalog_deleted_tabulars')) {
      return { rows: [], rowCount: 1 };
    }
    return { rows: [], rowCount: 1 };
  });
  const tableLocation = tableMetadata().location;
  const deleted = await value.softDeleteTabular(
    id, 'table', 10, 1, tableLocation,
  );

  assert.equal(deleted.type, 'table');
  assert.deepEqual(deleted.identifier, id);
  assert.equal(deleted.deletedAt, 1);
  assert.equal(deleted.expiresAt, 10);
  assert.equal(deleted.location, tableLocation);
  assert.deepEqual(value.namespaceChanges, [['events.daily']]);
  assert.ok(calls.some(({ sql }) =>
    sql.includes('previous_metadata_location')
  ));
  assert.ok(calls.some(({ sql }) =>
    sql.includes('deleted-tabular.purge-expired')
  ));

  value.namespaceChanges.length = 0;
  const view = await value.softDeleteTabular(id, 'view', 20, 2);
  assert.equal(view.type, 'view');
  assert.equal(value.viewSupportChecks, 1);
  assert.match(calls.at(-3).sql, /iceberg_type = 'VIEW'/);
});

test('soft deletion treats missing objects and insert conflicts explicitly',
  async () => {
    const missing = catalog(async () => ({ rows: [], rowCount: 0 }));
    assert.equal(await missing.value.softDeleteTabular(id, 'table', 10, 1),
      undefined);

    const duplicate = catalog(async (sql) => {
      if (sql.startsWith('DELETE FROM iceberg_tables')) {
        return {
          rows: [{ metadata_location: 's3://warehouse/meta.json' }],
          rowCount: 1,
        };
      }
      if (sql.startsWith('INSERT INTO iceberg_catalog_deleted_tabulars')) {
        return { rows: [], rowCount: 0 };
      }
      return { rows: [], rowCount: 1 };
    });
    await assert.rejects(
      duplicate.value.softDeleteTabular(id, 'table', 10, 1),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );
    await assert.rejects(
      duplicate.value.softDeleteTabular(id, 'function', 10, 1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      duplicate.value.softDeleteTabular(id, 'table', 1, 1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  });

test('lists scoped deleted-tabular pages and rejects invalid page requests',
  async () => {
    const first = deletedRow();
    const secondId = '22222222-2222-4333-8444-aabbeeffeedd';
    const second = { ...first, deleted_id: secondId };
    const { value, calls } = catalog(async () => ({ rows: [first, second] }));
    const page = await value.listDeletedTabularsPage({
      catalogName: 'main',
      pageToken: '',
      pageSize: 1,
    });

    assert.equal(page.values.length, 1);
    assert.equal(page.values[0].type, 'table');
    assert.deepEqual(page.values[0].identifier, id);
    assert.equal(page.values[0].location, first.table_location);
    assert.equal(typeof page.nextPageToken, 'string');
    assert.match(calls[0].sql, /deleted_id > \$2 ORDER BY deleted_id/);
    await assert.rejects(
      value.listDeletedTabularsPage({
        catalogName: ' ', pageToken: '', pageSize: 1,
      }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      value.listDeletedTabularsPage({
        catalogName: 'main', pageToken: 'bad', pageSize: 1001,
      }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  });

test('restores a table and its queued purge task', async () => {
  const state = tableMetadata();
  const metadataLocation = 's3://warehouse/events/daily/records/meta.json';
  const row = deletedRow({ metadataLocation });
  const current = { expires_at_ms: row.expires_at_ms, purge_started: false };
  const { value, calls } = catalog(async (sql) => {
    if (sql.startsWith('SELECT deleted_id, namespace_json')) {
      return { rows: [row] };
    }
    if (sql.startsWith('SELECT expires_at_ms, purge_started')) {
      return { rows: [current] };
    }
    if (sql.startsWith('INSERT INTO iceberg_tables')) {
      return { rows: [], rowCount: 1 };
    }
    return { rows: [], rowCount: 1 };
  }, { async read(path) {
    assert.equal(path, metadataLocation);
    return serialized(state);
  } });

  assert.equal(await value.restoreDeletedTabular(deletedId, 1), true);
  const insert = calls.find(({ sql }) =>
    sql.startsWith('INSERT INTO iceberg_tables')
  );
  assert.match(insert.sql, /iceberg_type\) VALUES/);
  assert.equal(insert.values.at(-1), 'TABLE');
  assert.ok(calls.some(({ sql }) => sql.includes("task_status = 'cancelled'")));
  assert.equal(value.locationWrites.length, 1);
  assert.equal(value.locationWrites[0][3], state.location);
});

test('refuses missing, expired, purging, invalid-time, and conflicting restores',
  async () => {
    const missing = catalog(async () => ({ rows: [] }));
    assert.equal(
      await missing.value.restoreDeletedTabular(deletedId, 1),
      false,
    );

    const expired = catalog(async () => ({
      rows: [deletedRow({ expiresAt: 1 })],
    }));
    await assert.rejects(
      expired.value.restoreDeletedTabular(deletedId, 1),
      { icebergCode: 'CATALOG_NOT_FOUND' },
    );

    const purging = catalog(async () => ({
      rows: [deletedRow({ purgeStarted: true })],
    }));
    await assert.rejects(
      purging.value.restoreDeletedTabular(deletedId, 1),
      { icebergCode: 'INVALID_OPERATION' },
    );

    const invalidTime = catalog(async () => ({ rows: [deletedRow()] }));
    await assert.rejects(
      invalidTime.value.restoreDeletedTabular(deletedId, -1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );

    const invalidPrevious = catalog(async () => ({
      rows: [deletedRow({ previousMetadataLocation: 42 })],
    }));
    await assert.rejects(
      invalidPrevious.value.restoreDeletedTabular(deletedId, 1),
      { icebergCode: 'INVALID_METADATA' },
    );

    const conflict = catalog(async (sql) => {
      if (sql.startsWith('SELECT deleted_id, namespace_json')) {
        return { rows: [deletedRow()] };
      }
      if (sql.startsWith('SELECT expires_at_ms, purge_started')) {
        return { rows: [{ expires_at_ms: Date.now() + 60_000 }] };
      }
      if (sql.startsWith('INSERT INTO iceberg_tables')) {
        return { rows: [], rowCount: 0 };
      }
      return { rows: [], rowCount: 1 };
    }, { async read() {
      return serialized(tableMetadata());
    } });
    await assert.rejects(
      conflict.value.restoreDeletedTabular(deletedId, 1),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );
  });

test('restores a view after reading and validating its metadata', async () => {
  const viewLocation = 's3://warehouse/events/daily/summary/metadata.json';
  const row = deletedRow({ type: 'VIEW', metadataLocation: viewLocation });
  const view = {
    'view-uuid': '11111111-2222-4333-8444-aabbeeffeedd',
    'format-version': 1,
    location: 's3://warehouse/events/daily/summary/',
    schemas: [schema],
    'current-version-id': 1,
    versions: [{
      'version-id': 1,
      'schema-id': 0,
      'timestamp-ms': 1n,
      summary: {},
      representations: [{ type: 'sql', dialect: 'spark', sql: 'SELECT 1' }],
      'default-namespace': ['events'],
    }],
    'version-log': [{ 'timestamp-ms': 1n, 'version-id': 1 }],
  };
  const { value, calls } = catalog(async (sql) => {
    if (sql.startsWith('SELECT deleted_id, namespace_json')) {
      return { rows: [row] };
    }
    if (sql.startsWith('SELECT expires_at_ms, purge_started')) {
      return { rows: [{ expires_at_ms: row.expires_at_ms }] };
    }
    if (sql.startsWith('INSERT INTO iceberg_tables')) {
      return { rows: [], rowCount: 1 };
    }
    return { rows: [], rowCount: 1 };
  }, { async read() {
    return serialized(view);
  } });

  assert.equal(await value.restoreDeletedTabular(deletedId, 1), true);
  assert.equal(value.viewSupportChecks, 1);
  assert.equal(value.locationWrites.length, 0);
  const insert = calls.find(({ sql }) =>
    sql.startsWith('INSERT INTO iceberg_tables')
  );
  assert.equal(insert.values.at(-1), 'VIEW');
});

test('purges expired tables and views while retrying failed table cleanup',
  async () => {
    const tableState = tableMetadata();
    tableState.properties['gc.enabled'] = 'false';
    const metadataLocation =
      's3://warehouse/events/daily/records/metadata/v1.json';
    const io = { async read() { return serialized(tableState); } };
    const table = deletedRow({
      metadataLocation,
      expiresAt: 1,
      purgeStarted: false,
    });
    const { value, calls } = catalog(async (sql) => {
      if (sql.startsWith('SELECT deleted_id, namespace_json')) {
        return { rows: [table] };
      }
      if (sql.startsWith(
        'UPDATE iceberg_catalog_deleted_tabulars SET purge_started'
      )) {
        return { rows: [], rowCount: 1 };
      }
      if (sql.startsWith('DELETE FROM iceberg_catalog_deleted_tabulars')) {
        return { rows: [], rowCount: 1 };
      }
      return { rows: [], rowCount: 1 };
    }, io);

    assert.deepEqual(await value.purgeExpiredDeletedTabulars(10, 2), {
      purged: 1,
      failed: 0,
    });
    assert.ok(calls.some(({ sql }) => sql.includes('BEGIN')));
    assert.ok(calls.some(({ sql }) => sql.includes('COMMIT')));

    const view = deletedRow({ type: 'VIEW', expiresAt: 1 });
    const viewCatalog = catalog(async (sql) => {
      if (sql.startsWith('SELECT deleted_id, namespace_json')) {
        return { rows: [view] };
      }
      if (sql.startsWith('DELETE FROM iceberg_catalog_deleted_tabulars')) {
        return { rows: [], rowCount: 1 };
      }
      return { rows: [], rowCount: 1 };
    });
    assert.deepEqual(
      await viewCatalog.value.purgeExpiredDeletedTabulars(10, 2),
      { purged: 1, failed: 0 },
    );

    const failed = catalog(async (sql) => {
      if (sql.startsWith('SELECT deleted_id, namespace_json')) {
        return { rows: [table] };
      }
      if (sql.startsWith(
        'UPDATE iceberg_catalog_deleted_tabulars SET purge_started'
      )) {
        return { rows: [], rowCount: 1 };
      }
      return { rows: [], rowCount: 1 };
    }, {
      async read() {
        throw new Error('metadata is unavailable');
      },
    });
    assert.deepEqual(await failed.value.purgeExpiredDeletedTabulars(10, 2), {
      purged: 0,
      failed: 1,
    });
    assert.ok(failed.calls.some(({ sql }) =>
      sql.includes('SET purge_started_at_ms = $1')
    ));
  });

test('detects shared purge metadata through exact and alias pointer scans',
  async () => {
    const references = {
      locations: ['s3://warehouse/events/table/metadata.json'],
      remotePaths: ['/events/table/metadata.json'],
      checkLocal: false,
      shares: (rows) => rows.some(({ metadata_location: location }) =>
        location === 's3://warehouse/events/table/metadata.json'
      ),
    };
    const exact = database(async () => ({ rows: [{ '?column?': 1 }] }));
    assert.equal(
      await hasSharedPurgeMetadata(exact.pool, references),
      true,
    );

    const noAliases = database(async (sql) => {
      assert.ok(!sql.startsWith('DECLARE'));
      return { rows: [] };
    });
    assert.equal(await hasSharedPurgeMetadata(noAliases.pool, {
      ...references,
      remotePaths: [],
    }), false);

    const alias = database(async (sql) => {
      if (sql.startsWith('FETCH')) {
        return { rows: [{
          metadata_location: 's3://warehouse/events/table/metadata.json',
        }] };
      }
      return { rows: [] };
    });
    assert.equal(await hasSharedPurgeMetadata(alias.pool, references), true);
    assert.ok(alias.calls.some(({ sql }) => sql.startsWith('DECLARE')));
    assert.ok(alias.calls.some(({ sql }) => sql.startsWith('FETCH')));

    let fetchCount = 0;
    const pages = database(async (sql) => {
      if (sql.startsWith('FETCH')) {
        fetchCount += 1;
        return {
          rows: fetchCount === 1
            ? Array.from({ length: 128 }, () => ({}))
            : [],
        };
      }
      return { rows: [] };
    });
    assert.equal(await hasSharedPurgeMetadata(pages.pool, {
      ...references,
      shares: () => false,
    }), false);
    assert.equal(fetchCount, 2);
  });
