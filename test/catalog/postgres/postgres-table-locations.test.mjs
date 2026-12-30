import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { PostgreSQLCatalogTableLocations } from
  '../../../dist/catalog/sql/postgres/locations/tables.js';

const warehouse = 's3://warehouse/';
const metadataLocation =
  's3://warehouse/events/records/metadata/v1.metadata.json';
const tableLocation = 's3://warehouse/events/records/';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};
const metadata = buildInitialMetadata(tableLocation, schema, {
  formatVersion: 2,
  now: 1,
}).metadata;
const serialized = new TextEncoder().encode(stringifyIcebergJson(metadata));

function database({ rows = [], pointer = metadataLocation } = {}) {
  const calls = [];
  const query = async (sql, values = []) => {
    calls.push({ sql, values });
    if (sql.includes('SELECT metadata_location FROM iceberg_tables')) {
      return { rows: pointer ? [{ metadata_location: pointer }] : [] };
    }
    return { rows: [], rowCount: 1 };
  };
  return {
    calls,
    pool: {
      async query(sql, values = []) {
        calls.push({ sql, values });
        if (sql.includes('FROM candidate_keys AS candidates')) {
          return { rows };
        }
        if (sql.includes('FROM iceberg_tables AS t LEFT JOIN')) {
          return { rows };
        }
        return { rows };
      },
      async connect() {
        return { query, release() {} };
      },
    },
  };
}

class TestTableLocations extends PostgreSQLCatalogTableLocations {
  constructor(pool, io, typedRecords = false) {
    super(pool, 'main', warehouse, false, typedRecords, io);
    this.indexed = [];
  }

  async writeTableLocation(...args) {
    this.indexed.push(args);
  }
}

function make(options = {}) {
  const { pool, calls } = database(options);
  const reads = [];
  const io = options.io ?? {
    async read(location) {
      reads.push(location);
      if (location !== metadataLocation) {
        throw new Error('missing metadata');
      }
      return serialized;
    },
  };
  const catalog = new TestTableLocations(
    pool, io, options.typedRecords ?? false,
  );
  return { catalog, calls, reads };
}

test('lists cached and resolved locations and repairs only current pointers',
  async () => {
    const rows = [
      {
        table_namespace: 'events.daily',
        table_name: 'uncached',
        metadata_location: metadataLocation,
      },
      {
        table_namespace: 'events',
        table_name: 'cached',
        metadata_location: metadataLocation,
        indexed_metadata_location: metadataLocation,
        indexed_table_location: 's3://warehouse/events/cached/',
      },
      {
        table_namespace: null,
        table_name: 'pending',
        metadata_location: null,
      },
    ];
    const { catalog, calls, reads } = make({ rows });

    const listed = await catalog.listTableLocations({
      overlappingLocation: 's3://warehouse/events/',
    });

    assert.deepEqual(listed, [
      {
        identifier: { namespace: ['events', 'daily'], name: 'uncached' },
        metadataLocation,
        location: tableLocation,
      },
      {
        identifier: { namespace: ['events'], name: 'cached' },
        metadataLocation,
        location: 's3://warehouse/events/cached/',
      },
      {
        identifier: { namespace: [], name: 'pending' },
        metadataLocation: undefined,
        location: undefined,
      },
    ]);
    assert.deepEqual(reads, [metadataLocation]);
    assert.equal(catalog.indexed.length, 1);
    assert.equal(catalog.indexed[0][3], tableLocation);
    assert.ok(calls.some(({ sql }) => sql.includes('candidate_keys AS')));
    assert.ok(calls.some(({ sql }) => sql.includes('DELETE FROM ' +
      'iceberg_catalog_table_location_dirty')));

    const stale = make({
      rows: [{
        table_namespace: 'events',
        table_name: 'changed',
        metadata_location: 's3://warehouse/events/records/metadata/old.json',
      }],
      io: { async read() { return serialized; } },
    });
    await stale.catalog.listTableLocations();
    assert.equal(stale.catalog.indexed.length, 0);
  });

test('falls back to full scans for unhashable filters and applies record typing',
  async () => {
    const { catalog, calls } = make({ typedRecords: true });
    await catalog.listTableLocations({ overlappingLocation: 'invalid' });
    const listing = calls.find(({ sql }) =>
      sql.includes('FROM iceberg_tables AS t LEFT JOIN')
    );
    assert.match(listing.sql, /t\.iceberg_type = 'TABLE'/);
    assert.doesNotMatch(listing.sql, /candidate_keys AS/);
  });

test('keeps unreadable rows visible and surfaces cancellation during reads',
  async () => {
    const row = {
      table_namespace: 'events',
      table_name: 'unknown',
      metadata_location: metadataLocation,
    };
    const unreadable = make({
      rows: [row],
      io: { async read() { throw new Error('corrupt metadata'); } },
    });
    assert.equal(
      (await unreadable.catalog.listTableLocations())[0].location,
      undefined,
    );

    const controller = new AbortController();
    const reason = new Error('cancel listing');
    const cancelled = make({
      rows: [row],
      io: {
        async read() {
          controller.abort(reason);
          throw new Error('read interrupted');
        },
      },
    });
    await assert.rejects(
      cancelled.catalog.listTableLocations({ signal: controller.signal }),
      (error) => error === reason,
    );
    const alreadyAborted = new AbortController();
    alreadyAborted.abort(reason);
    await assert.rejects(
      unreadable.catalog.listTableLocations({ signal: alreadyAborted.signal }),
      (error) => error === reason,
    );
  });
