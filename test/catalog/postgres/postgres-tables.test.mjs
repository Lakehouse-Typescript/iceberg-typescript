import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { commitStatusPolicy } from '../../../dist/commit/status.js';
import { UnverifiedTableLocationsError } from
  '../../../dist/catalog/sql/locations/errors.js';
import { PostgreSQLCatalogTables } from
  '../../../dist/catalog/sql/postgres/tables/index.js';

const warehouse = 's3://warehouse/';
const id = { namespace: ['events'], name: 'records' };
const schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

function metadata(location = 's3://warehouse/events/records/') {
  return buildInitialMetadata(location, schema, {
    formatVersion: 2,
    now: 1,
  }).metadata;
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

class TestTables extends PostgreSQLCatalogTables {
  constructor(pool, options = {}) {
    super(
      pool,
      'main',
      options.warehouse ?? warehouse,
      false,
      options.typedRecords ?? true,
      options.io,
    );
    this.namespaceProperties = options.namespaceProperties ?? {};
    this.listedLocations = options.listedLocations ?? [];
    this.pointers = options.pointers ?? {};
    this.pathChecks = [];
    this.availabilityChecks = [];
    this.inserts = [];
    this.locationDeletes = [];
    this.locationWrites = [];
  }

  async namespacePropertiesForTable() {
    return this.namespaceProperties;
  }

  async listTableLocations(options) {
    this.listOptions = options;
    return this.listedLocations;
  }

  async assertNoUnverifiedTableLocations() {
    if (this.unverified) {
      throw new Error('location index is dirty');
    }
  }

  async validateTablePathsAgainstCatalog(...args) {
    this.pathChecks.push(args);
    return new Set();
  }

  async assertTableLocationAvailable(...args) {
    this.availabilityChecks.push(args);
  }

  async publishMetadata(version, contents, codec, state, publish, tableKey) {
    const location =
      `s3://warehouse/events/records/metadata/${version}.metadata.json`;
    await publish(location);
    this.published = { version, contents, codec, state, tableKey, location };
    return location;
  }

  async insert(...args) {
    this.inserts.push(args);
  }

  async deleteTableLocation(client, key, pointer) {
    this.locationDeletes.push(key);
    if (pointer !== undefined) {
      return super.deleteTableLocation(client, key, pointer);
    }
  }

  async writeTableLocation(...args) {
    this.locationWrites.push(args);
  }

  async pointer(_key, kind) {
    return this.pointers[kind];
  }

  async changeNamespace(namespaces, work) {
    this.changedNamespaces = namespaces;
    return work(this.pool);
  }

  checkAvailability(objectId, location, options) {
    return PostgreSQLCatalogTables.prototype.assertTableLocationAvailable.call(
      this,
      objectId,
      location,
      options,
    );
  }

  insertUsingBase(...args) {
    return PostgreSQLCatalogTables.prototype.insert.call(this, ...args);
  }

  resolveCreate(objectId, location, stageCreate) {
    return PostgreSQLCatalogTables.prototype.resolveCreateTableLocation.call(
      this,
      objectId,
      location,
      stageCreate,
    );
  }
}

function serialized(value) {
  return new TextEncoder().encode(stringifyIcebergJson(value));
}

function ioFor(metadataByLocation = {}, listed = []) {
  return {
    async read(location) {
      const state = metadataByLocation[location];
      if (!state) {
        throw new Error('Missing metadata ' + location);
      }
      return state instanceof Uint8Array ? state : serialized(state);
    },
    async write(location, contents) {
      metadataByLocation[location] = contents;
    },
    async *listFiles() {
      yield* listed;
    },
    async delete(location) {
      this.deleted ??= [];
      this.deleted.push(location);
    },
  };
}

test('creates tables and prepares staged metadata at catalog locations',
  async () => {
    const { pool } = database();
    const value = new TestTables(pool, { io: ioFor() });
    value.resolveCreateTableLocation = async (_id, custom) => ({
      namespaceLocation: 's3://warehouse/events/',
      root: custom ?? 's3://warehouse/events/records/',
    });

    const created = await value.createTable(id, schema, { formatVersion: 2 });

    assert.equal(created.metadata.location, 's3://warehouse/events/records/');
    assert.deepEqual(value.availabilityChecks[0].slice(0, 2), [
      id,
      's3://warehouse/events/records/',
    ]);
    assert.equal(value.published.version, 0);
    assert.equal(value.inserts[0][1], 'table');

    const signal = new AbortController().signal;
    await value.createTable(id, schema, { signal });
    assert.equal(value.availabilityChecks[1][2].signal, signal);

    const custom = await value.createTable(id, schema, {
      location: 's3://warehouse/custom/records/',
    });
    assert.equal(custom.metadata.location, 's3://warehouse/custom/records/');
    assert.equal(
      value.availabilityChecks[2][2].overlapCode,
      'INVALID_ARGUMENT',
    );
    assert.equal(value.availabilityChecks[2][2].checkEmpty, true);

    const aborted = new AbortController();
    aborted.abort();
    await assert.rejects(value.createTable(id, schema, {
      signal: aborted.signal,
    }));
  });

test('resolves namespace, custom, and staged table roots safely', async () => {
  const { pool } = database();
  const value = new TestTables(pool, {
    io: ioFor(),
    namespaceProperties: { location: 's3://warehouse/custom/' },
  });

  assert.deepEqual(await value.resolveCreate(id), {
    namespaceLocation: 's3://warehouse/custom',
    root: 's3://warehouse/custom/records',
  });
  const staged = await value.resolveCreate(id, undefined, true);
  assert.ok(staged.root.startsWith('s3://warehouse/custom/__stage_'));
  await assert.rejects(
    value.resolveCreate(id, 's3://warehouse/custom/explicit/', true),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const outside = new TestTables(pool, {
    io: ioFor(),
    namespaceProperties: { location: 's3://outside/events/' },
  });
  await assert.rejects(outside.resolveCreate(id), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('prepares table metadata and checks live or deleted pointer existence',
  async () => {
    const { pool } = database();
    const value = new TestTables(pool, { io: ioFor() });

    const prepared = await value.prepareTableMetadata(id, schema, {
      formatVersion: 2,
    });
    assert.equal(prepared.location, 's3://warehouse//events/records');
    assert.equal(value.pathChecks.length, 1);
    assert.deepEqual(value.availabilityChecks[0][2], {
      namespaceLocation: 's3://warehouse//events',
      checkEmpty: false,
    });

    const custom = await value.prepareTableMetadata(id, schema, {
      location: 's3://warehouse/custom/records/',
      formatVersion: 2,
    });
    assert.equal(custom.location, 's3://warehouse/custom/records');
    assert.equal(value.availabilityChecks[1][2].checkEmpty, true);
    assert.equal(await value.tableOrViewExists(id), false);

    const present = new TestTables(database(async (sql) => {
      if (sql.includes('SELECT 1 FROM iceberg_tables WHERE')) {
        return { rows: [{ present: 1 }] };
      }
      return undefined;
    }).pool);
    assert.equal(await present.tableOrViewExists(id), true);
  });

test('inserts tables through the base pointer path and rejects collisions',
  async () => {
    const state = metadata();
    const location =
      's3://warehouse/events/records/metadata/v1.metadata.json';
    const { pool, calls } = database(async (sql) => {
      if (sql.startsWith('INSERT INTO iceberg_tables')) {
        return { rows: [], rowCount: 1 };
      }
      return undefined;
    });
    const value = new TestTables(pool);

    await value.insertUsingBase(
      ['main', 'events', 'records'],
      'table',
      location,
      commitStatusPolicy(state),
      false,
      state,
    );

    assert.equal(value.changedNamespaces[0], 'events');
    assert.equal(value.locationWrites.length, 1);
    assert.equal(value.locationWrites[0][3], state.location);
    assert.ok(calls.some(({ sql }) =>
      sql.startsWith('INSERT INTO iceberg_tables') &&
      sql.includes('iceberg_type')));

    const deleted = new TestTables(database(async (sql) => {
      if (sql.includes('FROM iceberg_catalog_deleted_tabulars')) {
        return { rows: [{ present: 1 }] };
      }
      return undefined;
    }).pool);
    await assert.rejects(
      deleted.insertUsingBase(
        ['main', 'events', 'records'],
        'table',
        location,
        commitStatusPolicy(state),
        false,
        state,
      ),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );

    const duplicate = new TestTables(database(async (sql) => {
      if (sql.startsWith('INSERT INTO iceberg_tables')) {
        return { rows: [], rowCount: 0 };
      }
      return undefined;
    }).pool);
    await assert.rejects(
      duplicate.insertUsingBase(
        ['main', 'events', 'records'],
        'table',
        location,
        commitStatusPolicy(state),
        false,
        state,
      ),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );
  });

test('checks overlapping catalog objects, unverified rows, and reservations',
  async () => {
    const { pool } = database(async (sql) => {
      if (sql.includes('iceberg_catalog_table_location_reservations')) {
        return { rows: [] };
      }
      return undefined;
    });
    const value = new TestTables(pool, {
      io: ioFor(),
      listedLocations: [
        {
          identifier: id,
          location: 's3://warehouse/events/records/',
        },
        { identifier: { namespace: ['events'], name: 'unknown' } },
      ],
    });

    await value.checkAvailability(id, 's3://warehouse/events/records/', {
      namespaceLocation: 's3://warehouse/events/',
    });
    assert.match(value.listOptions.overlappingLocation,
      /s3:\/\/warehouse\/events\/records\/$/);

    const signal = new AbortController().signal;
    value.listedLocations = [{
      identifier: { namespace: ['events'], name: 'other' },
      location: 's3://warehouse/events/other/',
    }];
    await value.checkAvailability(id, 's3://warehouse/events/records/', {
      namespaceLocation: 's3://warehouse/events/',
      signal,
    });
    assert.equal(value.listOptions.signal, signal);

    value.listedLocations = [{
      identifier: { namespace: ['events'], name: 'owner' },
      location: 's3://warehouse/events/records/child/',
    }];
    await assert.rejects(
      value.checkAvailability(id, 's3://warehouse/events/records/', {}),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );

    value.listedLocations = [{
      identifier: { namespace: ['events'], name: 'unknown' },
      metadataLocation: 's3://warehouse/events/unknown/metadata.json',
    }];
    await assert.rejects(
      value.checkAvailability(id, 's3://warehouse/events/records/', {}),
      { icebergCode: 'INVALID_OPERATION' },
    );

    value.listedLocations = [];
    value.unverified = true;
    await assert.rejects(
      value.checkAvailability(id, 's3://warehouse/events/records/', {}),
      /location index is dirty/,
    );

    const sameKey = new TestTables(database(async (sql) => {
      if (sql.includes('iceberg_catalog_table_location_reservations')) {
        return {
          rows: [{
            catalog_name: 'main',
            table_namespace: 'events',
            table_name: 'records',
            table_location: 's3://warehouse/events/records/child/',
          }],
        };
      }
      return undefined;
    }).pool, { io: ioFor() });
    await assert.rejects(
      sameKey.checkAvailability(id, 's3://warehouse/events/records/', {
        namespaceLocation: 's3://warehouse/events/',
        overlapCode: 'INVALID_ARGUMENT',
      }),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );
  });

test('checks reservation overlaps and custom table roots for emptiness',
  async () => {
    const { pool } = database(async (sql) => {
      if (sql.includes('iceberg_catalog_table_location_reservations')) {
        return {
          rows: [{
            catalog_name: 'other',
            table_namespace: 'events',
            table_name: 'owner',
            table_location: 's3://warehouse/events/owner/',
          }],
        };
      }
      return undefined;
    });
    const io = ioFor();
    const value = new TestTables(pool, { io });

    await assert.rejects(
      value.checkAvailability(id, 's3://warehouse/events/owner/child/', {
        overlapCode: 'INVALID_ARGUMENT',
      }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );

    const malformed = new TestTables(database(async (sql) => {
      if (sql.includes('iceberg_catalog_table_location_reservations')) {
        return {
          rows: [{
            catalog_name: 'other',
            table_namespace: 'events',
            table_name: 'owner',
            table_location: null,
          }],
        };
      }
      return undefined;
    }).pool, { io: ioFor() });
    await assert.rejects(
      malformed.checkAvailability(id, 's3://warehouse/events/records/', {
        namespaceLocation: 's3://warehouse/events/',
      }),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );

    const populated = new TestTables(pool, {
      io: ioFor({}, [{ path: 's3://warehouse/custom/file.parquet' }]),
    });
    populated.listedLocations = [];
    await assert.rejects(
      populated.checkAvailability(id, 's3://warehouse/custom/', {
        checkEmpty: true,
        namespaceLocation: 's3://warehouse/',
      }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );

    const empty = new TestTables(database().pool, { io: ioFor() });
    await empty.checkAvailability(id, 's3://warehouse/custom/', {
      checkEmpty: true,
      namespaceLocation: 's3://warehouse/',
    });
  });

test('registers and unregisters a table with optimistic pointer checks',
  async () => {
    const metadataLocation =
      's3://warehouse/events/records/metadata/00001-table.metadata.json';
    const state = metadata();
    const { pool, calls } = database(async (sql) => {
      if (sql.includes('deleted_pointer AS (DELETE FROM iceberg_tables')) {
        return { rows: [{ pointer_deleted: true }], rowCount: 1 };
      }
      if (sql.includes(
        'INSERT INTO iceberg_catalog_table_location_reservations',
      )) {
        return { rows: [], rowCount: 1 };
      }
      return undefined;
    });
    const io = ioFor({ [metadataLocation]: state });
    const value = new TestTables(pool, {
      io,
      pointers: { table: metadataLocation },
    });
    value.assertTableLocationAvailable = async () => {};

    const registered = await value.registerTable(id, metadataLocation);

    assert.equal(registered.metadata.location, state.location);
    assert.equal(value.pathChecks.length, 1);
    assert.equal(value.inserts[0][2], metadataLocation);
    const removed = await value.unregisterTable(id);
    assert.equal(removed.metadataLocation, metadataLocation);
    assert.equal(value.locationDeletes.length, 1);
    assert.ok(calls.some(({ sql }) => sql.includes('metadata_location = $4')));
    assert.ok(calls.some(({ sql }) => sql.includes(
      'INSERT INTO iceberg_catalog_table_location_reservations',
    )));
  });

test('registration ignores only its own unregistered location reservation',
  async () => {
    const metadataLocation =
      's3://warehouse/events/records/metadata/00001-table.metadata.json';
    const state = metadata();
    const { pool, calls } = database(async (sql) => {
      if (sql.includes('iceberg_catalog_table_location_reservations')) {
        return {
          rows: sql.includes('NOT (catalog_name = $2')
            ? []
            : [{
              catalog_name: 'main',
              table_namespace: 'events',
              table_name: 'records',
              table_location: state.location,
            }],
        };
      }
      return undefined;
    });
    const value = new TestTables(pool, {
      io: ioFor({ [metadataLocation]: state }),
    });
    value.listNamespaceLocations = async () => [];
    value.assertTableLocationAvailable = (...args) =>
      value.checkAvailability(...args);
    let validations = 0;
    value.validateTablePathsAgainstCatalog = async () => {
      if (validations++ === 0) {
        throw new UnverifiedTableLocationsError();
      }
      return new Set();
    };

    const registered = await value.registerTable(id, metadataLocation);

    assert.equal(registered.metadata.location, state.location);
    assert.ok(calls.some(({ sql }) =>
      sql.includes('NOT (catalog_name = $2 AND table_namespace = $3')
    ));
  });

test('recovers registration validation and forwards signals', async () => {
  const metadataLocation =
    's3://warehouse/events/records/metadata/00001-table.metadata.json';
  const state = metadata();
  const value = new TestTables(database().pool, {
    io: ioFor({ [metadataLocation]: state }),
  });
  let validations = 0;
  value.validateTablePathsAgainstCatalog = async (...args) => {
    value.pathChecks.push(args);
    if (validations++ === 0) {
      throw new UnverifiedTableLocationsError();
    }
  };
  const signal = new AbortController().signal;
  const registered = await value.registerTable(id, metadataLocation, {
    signal,
    validate: async (tableMetadata, path) => {
      assert.equal(tableMetadata.location, state.location);
      assert.equal(path, metadataLocation);
    },
  });

  assert.equal(registered.metadata.location, state.location);
  assert.equal(value.pathChecks.length, 2);
  assert.equal(value.availabilityChecks[0][2].signal, signal);

  const invalid = new TestTables(database().pool, {
    io: ioFor({ [metadataLocation]: state }),
  });
  invalid.validateTablePathsAgainstCatalog = async () => {
    throw new Error('path validation failed');
  };
  await assert.rejects(
    invalid.registerTable(id, metadataLocation),
    /path validation failed/,
  );
});

test(
  'rejects unavailable or changed table pointers during unregister',
  async () => {
  const { pool } = database(async (sql) => {
    if (sql.includes('deleted_pointer AS (DELETE FROM iceberg_tables')) {
      return { rows: [{ pointer_deleted: false }], rowCount: 1 };
    }
    return undefined;
  });
  const value = new TestTables(pool, {
    io: ioFor({
      's3://warehouse/events/records/metadata/v1.json': metadata(),
    }),
    pointers: { table: 's3://warehouse/events/records/metadata/v1.json' },
  });

  await assert.rejects(value.unregisterTable(id), {
    icebergCode: 'COMMIT_CONFLICT',
  });
  const missing = new TestTables(pool, { io: ioFor() });
  await assert.rejects(missing.unregisterTable(id), {
    icebergCode: 'CATALOG_NOT_FOUND',
  });
});

test(
  'renames tables and reports conflicts or missing source rows',
  async () => {
  const { pool, calls } = database(async (sql) => {
    if (sql.includes('moved AS (')) {
      return { rows: [{ moved: true }], rowCount: null };
    }
    return undefined;
  });
  const value = new TestTables(pool);
  const destination = { namespace: ['events'], name: 'renamed' };

  await value.renameTable(id, destination);
  assert.deepEqual(value.changedNamespaces, ['events', 'events']);
  assert.deepEqual(value.locationDeletes, [
    ['main', 'events', 'renamed'],
  ]);
  assert.ok(calls.some(({ sql }) =>
    sql.includes('UPDATE iceberg_catalog_table_location_prefixes')
  ));

  const missing = new TestTables(database(async (sql) => {
    if (sql.includes('moved AS (')) {
      return { rows: [{ moved: false }] };
    }
    return undefined;
  }).pool);
  await assert.rejects(missing.renameTable(id, destination), {
    icebergCode: 'CATALOG_NOT_FOUND',
  });

  const duplicate = new TestTables(database(async (sql) => {
    if (sql.includes('moved AS (')) {
      const error = new Error('duplicate key');
      error.code = '23505';
      throw error;
    }
    return undefined;
  }).pool);
  await assert.rejects(duplicate.renameTable(id, destination), {
    icebergCode: 'CATALOG_ALREADY_EXISTS',
  });
});

test(
  'drops catalog pointers and optionally purges metadata files',
  async () => {
  const metadataLocation =
    's3://warehouse/events/records/metadata/v1.json';
  const state = metadata();
  const io = ioFor({ [metadataLocation]: state });
  const { pool, calls } = database(async (sql) => {
    if (sql.startsWith('DELETE FROM iceberg_tables')) {
      return { rows: [], rowCount: 1 };
    }
    if (
      sql.startsWith('SELECT 1 FROM iceberg_tables WHERE metadata_location')
    ) {
      return { rows: [] };
    }
    if (sql.startsWith('FETCH FORWARD')) {
      return { rows: [] };
    }
    return undefined;
  });
  const value = new TestTables(pool, {
    io,
    pointers: { table: metadataLocation },
  });

  assert.equal(await value.dropTable(id), true);
  assert.equal(value.locationDeletes.length, 1);
  value.locationDeletes.length = 0;
  assert.equal(await value.dropTable(id, { purge: true }), true);
  assert.deepEqual(io.deleted, [metadataLocation]);
  assert.equal(value.locationDeletes.length, 1);
  assert.ok(calls.some(({ sql }) =>
    sql.startsWith('DELETE FROM iceberg_tables')
  ));

  const missing = new TestTables(pool);
  assert.equal(await missing.dropTable(id, { purge: true }), false);
  await assert.rejects(missing.dropTable(id, { purge: 'yes' }), {
    icebergCode: 'INVALID_ARGUMENT',
  });

  const conflict = new TestTables(database(async (sql) => {
    if (sql.startsWith('DELETE FROM iceberg_tables')) {
      return { rows: [], rowCount: 0 };
    }
    return undefined;
  }).pool, {
    io: ioFor({ [metadataLocation]: state }),
    pointers: { table: metadataLocation },
  });
  await assert.rejects(conflict.dropTable(id, { purge: true }), {
    icebergCode: 'COMMIT_CONFLICT',
  });

  const gcDisabled = {
    ...state,
    properties: { ...state.properties, 'gc.enabled': 'false' },
  };
  const skipped = new TestTables(database(async (sql) => {
    if (sql.startsWith('DELETE FROM iceberg_tables')) {
      return { rows: [], rowCount: 1 };
    }
    return undefined;
  }).pool, {
    io: ioFor({ [metadataLocation]: gcDisabled }),
    pointers: { table: metadataLocation },
  });
  assert.equal(await skipped.dropTable(id, { purge: true }), true);
  assert.equal(skipped.locationDeletes.length, 0);
});

test(
  'creates, replaces, and create-or-replaces table transactions',
  async () => {
  const metadataByLocation = {};
  const { pool } = database();
  const value = new TestTables(pool, { io: ioFor(metadataByLocation) });
  value.publishTablePointer = async (_key, _expected, location, state) => {
    value.pointers.table = location;
    metadataByLocation[location] = state;
  };
  value.cleanupMetadataHistory = async () => {};

  const created = await value.createTransaction(
    id,
    schema,
    async (tx) => tx.table.updateProperties({ created: 'yes' }),
    { formatVersion: 2 },
  );
  assert.equal(created.metadata.properties.created, 'yes');
  metadataByLocation[created.metadataLocation] = created.metadata;
  value.pointers.table = created.metadataLocation;

  const replaced = await value.replaceTransaction(
    id,
    schema,
    async (tx) => tx.table.updateProperties({ replaced: 'yes' }),
    { location: 's3://warehouse/moved/records/' },
    { signal: new AbortController().signal },
  );
  assert.equal(replaced.metadata.properties.replaced, 'yes');
  assert.equal(replaced.metadata.location, 's3://warehouse/moved/records');
  assert.deepEqual(value.availabilityChecks[1][1],
    's3://warehouse/moved/records');
  assert.equal(value.availabilityChecks[1][2].checkEmpty, true);
  assert.equal(value.availabilityChecks[1][2].overlapCode,
    'INVALID_ARGUMENT');
  assert.equal(value.availabilityChecks[1][2].tableUuid,
    created.metadata['table-uuid']);
  assert.ok(value.availabilityChecks[1][2].signal instanceof AbortSignal);

  const recreated = await value.createOrReplaceTransaction(
    id,
    schema,
    async (tx) => tx.table.updateProperties({ recreated: 'yes' }),
  );
  assert.equal(recreated.metadata.properties.recreated, 'yes');

  const noViews = new TestTables(database().pool, {
    io: ioFor(),
    typedRecords: false,
  });
  const noViewSupport = await noViews.createTransaction(
    id,
    schema,
    () => {},
  );
  assert.equal(noViewSupport.metadata.location,
    's3://warehouse//events/records');
});
