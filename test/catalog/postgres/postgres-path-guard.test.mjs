import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { createStorageLocationPathCache, locationIdentity }
  from '../../../dist/catalog/sql/locations/location.js';
import { assertProbesDoNotOverlap } from
  '../../../dist/catalog/sql/locations/reservation-overlap.js';
import { allowedTableSnapshotFiles } from
  '../../../dist/catalog/sql/locations/table-paths.js';
import { PostgreSQLCatalogPathGuard } from
  '../../../dist/catalog/sql/postgres/security/path-guard.js';

const warehouse = 's3://warehouse/';
const key = ['main', 'events', 'current'];
const schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};

function metadata(location = 's3://warehouse/db/table/') {
  return buildInitialMetadata(location, schema, {
    formatVersion: 2,
    now: 1,
  }).metadata;
}

function database({
  indexed = [],
  active = [],
  reservations = [],
  dirty = [],
  candidates = [],
  pointer = [],
  refreshedMetadataLocation,
} = {}) {
  const calls = [];
  async function query(sql, values = []) {
    calls.push({ sql, values });
    if (sql.includes('candidate_keys AS (')) {
      return { rows: candidates };
    }
    if (sql.includes('iceberg_catalog_table_location_dirty AS dirty')) {
      return { rows: dirty };
    }
    if (
      sql.includes('iceberg_catalog_table_location_reservations WHERE') &&
      sql.includes('expires_at_ms > $1 AND NOT')
    ) {
      return { rows: reservations };
    }
    if (sql.includes('FROM iceberg_catalog_table_locations WHERE NOT')) {
      return { rows: indexed };
    }
    if (sql.includes('FROM iceberg_tables AS t LEFT JOIN')) {
      return { rows: active };
    }
    if (sql.includes('SELECT metadata_location FROM iceberg_tables WHERE')) {
      return {
        rows: refreshedMetadataLocation === undefined
          ? pointer
          : [{ metadata_location: refreshedMetadataLocation }],
      };
    }
    return { rows: [] };
  }
  const pool = {
    query,
    async connect() {
      return {
        query,
        release() {},
      };
    },
  };
  return { pool, calls };
}

class TestPathGuard extends PostgreSQLCatalogPathGuard {
  constructor(pool, io, typedRecords = false) {
    super(pool, 'main', warehouse, false, typedRecords, io);
  }

  validate(metadataValue, objectKey = key, options) {
    return this.validateTablePathsAgainstCatalog(
      metadataValue,
      objectKey,
      options,
    );
  }

  locations(objectKey = key, tableUuid) {
    return this.otherTableLocations(objectKey, tableUuid);
  }

  overlap(objectKey, tableUuid, locations, tableLocationProbe = true) {
    return this.assertNoOverlappingReservedLocations(
      objectKey,
      tableUuid,
      locations,
      undefined,
      tableLocationProbe,
    );
  }

  verify(objectKey = key) {
    return this.assertNoUnverifiedTableLocations(objectKey);
  }

  allowed(metadataValue, reservedLocations, options = {}) {
    return allowedTableSnapshotFiles(
      this.io,
      warehouse,
      metadataValue,
      reservedLocations,
      options,
    );
  }
}

function makeGuard(options = {}) {
  const { pool, calls } = database(options);
  const io = options.io ?? {
    async read() {
      throw new Error('unexpected read');
    },
  };
  const guard = new TestPathGuard(pool, io, options.typedRecords ?? false);
  guard.isSharedTableLocation = async () => false;
  return { guard, calls };
}

test('collects indexed, reserved, and cached active PostgreSQL locations',
  async () => {
    const { guard, calls } = makeGuard({
      indexed: [{
        catalog_name: 'main',
        table_namespace: 'events',
        table_name: 'indexed',
        metadata_location: 's3://warehouse/indexed/metadata.json',
        table_location: 's3://warehouse/indexed/',
      }],
      reservations: [{
        catalog_name: 'main',
        table_namespace: 'events',
        table_name: 'reserved',
        table_location: 's3://warehouse/reserved/',
      }],
      active: [
        {
          catalog_name: 'main',
          table_namespace: 'events',
          table_name: 'cached',
          metadata_location: 's3://warehouse/cached/metadata.json',
          indexed_metadata_location: 's3://warehouse/cached/metadata.json',
          indexed_table_location: 's3://warehouse/cached/',
        },
        {
          catalog_name: 'main',
          table_namespace: 'events',
          table_name: 'current',
          metadata_location: 's3://warehouse/current/metadata.json',
        },
      ],
    });

    assert.deepEqual(await guard.locations(), [
      's3://warehouse/indexed/',
      's3://warehouse/indexed/metadata.json',
      's3://warehouse/reserved/',
      's3://warehouse/cached/',
      's3://warehouse/cached/metadata.json',
    ]);
    const activeQuery = calls.find(({ sql }) =>
      sql.includes('FROM iceberg_tables AS t LEFT JOIN')
    );
    assert.match(
      activeQuery.sql,
      /coalesce\(to_jsonb\(t\)->>'iceberg_type', 'TABLE'\)/,
    );
  });

test('refreshes an uncached active location from its metadata', async () => {
  const activeMetadataLocation = 's3://warehouse/active/metadata.json';
  const activeMetadata = metadata('s3://warehouse/active/');
  const io = {
    async read(location) {
      assert.equal(location, activeMetadataLocation);
      return new TextEncoder().encode(stringifyIcebergJson(activeMetadata));
    },
  };
  const { pool } = database({
    active: [{
      catalog_name: 'main',
      table_namespace: 'events',
      table_name: 'active',
      metadata_location: activeMetadataLocation,
    }],
    refreshedMetadataLocation: activeMetadataLocation,
  });
  const guard = new TestPathGuard(pool, io);
  guard.isSharedTableLocation = async () => false;
  const writes = [];
  guard.writeTableLocation = async (...args) => writes.push(args);

  assert.deepEqual(await guard.locations(), [
    's3://warehouse/active/',
    activeMetadataLocation,
  ]);
  assert.equal(writes.length, 1);
  assert.deepEqual(writes[0].slice(1), [
    ['main', 'events', 'active'],
    activeMetadataLocation,
    's3://warehouse/active/',
    true,
  ]);
});

test('rejects active or dirty catalog rows that cannot be verified', async () => {
  const missingMetadata = makeGuard({
    active: [{ catalog_name: 'main', table_namespace: 'events' }],
  });
  await assert.rejects(missingMetadata.guard.locations(), {
    icebergCode: 'INVALID_OPERATION',
  });

  const { guard, calls } = makeGuard({
    typedRecords: true,
    dirty: [{ '?column?': 1 }],
  });
  await assert.rejects(guard.verify(), {
    icebergCode: 'INVALID_OPERATION',
  });
  assert.match(calls.at(-1).sql, /t\.iceberg_type = 'TABLE'/);
});

test('allows retained snapshot statistics and excludes metadata history',
  async () => {
    const state = metadata();
    state['partition-statistics'] = [{
      'snapshot-id': 1n,
      'file-size-in-bytes': 24n,
      'statistics-path':
        's3://warehouse/db/table/metadata/statistics.puffin',
    }];
    state['metadata-log'] = [{
      'metadata-file': 's3://warehouse/db/table/metadata/v1.json',
      'timestamp-ms': 1n,
    }];
    state['partition-statistics'].push({
      'snapshot-id': 2n,
      'file-size-in-bytes': 24n,
      'statistics-path': 's3://warehouse/db/table/metadata/v1.json',
    });
    const { guard } = makeGuard();

    const allowed = await guard.allowed(state, []);

    assert.deepEqual([...allowed], [
      locationIdentity(
        's3://warehouse/db/table/metadata/statistics.puffin',
      ),
    ]);
  });

test('filters encrypted snapshots when validation is explicitly allowed',
  async () => {
    const state = metadata();
    state.snapshots = [{
      'snapshot-id': 1n,
      'timestamp-ms': 1n,
      'sequence-number': 1n,
      'key-id': 'key-1',
      'manifest-list': 's3://warehouse/db/owner/manifest-list.avro',
    }];
    const { guard } = makeGuard();

    const allowed = await guard.allowed(state, [], {
      allowEncryptedSnapshots: true,
    });
    assert.equal(allowed.size, 1);
    assert.ok(allowed.has(
      locationIdentity('s3://warehouse/db/owner/manifest-list.avro'),
    ));
  });

test('validates metadata that retains a previously owned external statistics file',
  async () => {
  const previous = metadata('s3://warehouse/events/table/');
    previous['partition-statistics'] = [{
      'snapshot-id': 1n,
      'file-size-in-bytes': 24n,
      'statistics-path': 's3://warehouse/db/owner/statistics.puffin',
    }];
    const io = {
      async read() {
        return new TextEncoder().encode(stringifyIcebergJson(previous));
      },
    };
    const { guard } = makeGuard({ io });
    guard.pointer = async () => 's3://warehouse/db/table/metadata/v2.json';
    guard.otherTableLocations = async () => [];
    const next = structuredClone(previous);

    const files = await guard.validate(next, key);

    assert.ok(files.has('s3://warehouse/db/owner/statistics.puffin'));
  });

test('skips snapshot validation when callers disable snapshot files', async () => {
  const state = metadata('s3://warehouse/events/table/');
  state.snapshots = [{
    'snapshot-id': 1n,
    'timestamp-ms': 1n,
    'sequence-number': 1n,
    'manifest-list': 's3://warehouse/db/owner/manifest-list.avro',
  }];
  const { guard, calls } = makeGuard({
    pointer: [{
      metadata_location: 's3://warehouse/db/table/metadata/v1.json',
    }],
  });

  const files = await guard.validate(
    state,
    key,
    { includeSnapshotFiles: false },
  );

  assert.deepEqual(files, new Set());
  assert.equal(
    calls.filter(({ sql }) => sql.includes('candidate_keys AS (')).length,
    1,
  );
});

test('checks prefix-indexed overlaps and falls back for unsupported paths',
  async () => {
    const indexed = makeGuard({
      candidates: [{
        catalog_name: 'main',
        table_namespace: 'events',
        table_name: 'owner',
        table_location: 's3://warehouse/db/owner/',
        metadata_location: 's3://warehouse/db/owner/metadata.json',
      }],
    });
    await assert.rejects(
      indexed.guard.overlap(key, undefined, [
        's3://warehouse/db/table/',
        's3://warehouse/db/owner/data/file.parquet',
      ]),
      { icebergCode: 'INVALID_METADATA' },
    );
    assert.equal(
      indexed.calls.filter(({ sql }) => sql.includes('candidate_keys AS ('))
        .length,
      1,
    );

    const fallback = makeGuard();
    fallback.guard.otherTableLocations = async () => [
      's3://warehouse/db/owner/',
    ];
    await assert.rejects(
      fallback.guard.overlap(key, undefined, [
        's3://warehouse/db/table/',
        's3://warehouse/db/owner/%2e%2e/file.parquet',
      ]),
      { icebergCode: 'INVALID_METADATA' },
    );

    const many = makeGuard();
    many.guard.otherTableLocations = async () => [];
    await many.guard.overlap(
      key,
      undefined,
      Array.from({ length: 257 }, (_, index) =>
        `s3://warehouse/db/table/file-${index}`
      ),
    );

    const tooMany = makeGuard();
    tooMany.guard.otherTableLocations = async () => [];
    await tooMany.guard.overlap(
      key,
      undefined,
      Array.from({ length: 4_097 }, (_, index) =>
        `s3://warehouse/db/table/file-${index}`
      ),
    );
  });

test('classifies table-root and referenced-path overlaps separately', () => {
  const probeOverlap = (probes, reserved) => assertProbesDoNotOverlap(
    probes, reserved, createStorageLocationPathCache(),
  );

  assert.throws(
    () => probeOverlap(
      ['s3://warehouse/db/owner/', 's3://warehouse/db/table/data/file'],
      ['s3://warehouse/db/owner/data/'],
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(
    () => probeOverlap(
      ['s3://warehouse/db/table/', 's3://warehouse/db/owner/data/file'],
      ['s3://warehouse/db/owner/'],
    ),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.doesNotThrow(() => probeOverlap(
    ['s3://warehouse/db/table/', 's3://warehouse/db/table/data/file'],
    ['s3://warehouse/db/owner/'],
  ));
});

test('handles unverified and shared prefix-index rows', async () => {
  const activeMetadataLocation = 's3://warehouse/active/metadata.json';
  const activeMetadata = metadata('s3://warehouse/db/owner/');
  const refreshed = makeGuard({
    candidates: [{ unverified: true }],
    active: [{
      catalog_name: 'main',
      table_namespace: 'events',
      table_name: 'active',
      metadata_location: activeMetadataLocation,
    }],
    refreshedMetadataLocation: activeMetadataLocation,
    io: {
      async read(location) {
        assert.equal(location, activeMetadataLocation);
        return new TextEncoder().encode(stringifyIcebergJson(activeMetadata));
      },
    },
  });
  await assert.rejects(
    refreshed.guard.overlap(
      key, undefined, ['s3://warehouse/db/owner/'],
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const stillDirty = makeGuard({
    candidates: [{ unverified: true }],
    dirty: [{ '?column?': 1 }],
  });
  await assert.rejects(
    stillDirty.guard.overlap(key, undefined, ['s3://warehouse/db/table/']),
    { icebergCode: 'INVALID_OPERATION' },
  );

  const shared = makeGuard({
    candidates: [
      {
        catalog_name: 'main',
        table_namespace: 'events',
        table_name: 'shared',
        table_location: 's3://warehouse/db/shared/',
        metadata_location: 's3://warehouse/db/shared/metadata.json',
      },
      { catalog_name: 'main' },
    ],
    reservations: [{
      catalog_name: 'main',
      table_namespace: 'events',
      table_name: 'invalid',
      table_location: 42,
    }, {
      catalog_name: 'main',
      table_namespace: 'events',
      table_name: 'reserved',
      table_location: 's3://warehouse/db/reserved/',
    }],
  });
  shared.guard.isSharedTableLocation = async (_key, _uuid, row) =>
    row.table_name === 'shared';

  await shared.guard.overlap(key, undefined, ['s3://warehouse/db/table/']);

  const typed = makeGuard({
    typedRecords: true,
    candidates: [{
      catalog_name: 'main',
      table_namespace: 'events',
      table_name: 'shared',
      table_location: 's3://warehouse/db/shared/',
    }],
  });
  await typed.guard.overlap(key, undefined, ['s3://warehouse/db/table/']);
  assert.match(typed.calls[0].sql, /t\.iceberg_type = 'TABLE'/);
});

test('skips shared indexed and active rows and queries typed table records',
  async () => {
    const shared = makeGuard({
      indexed: [{
        catalog_name: 'main',
        table_namespace: 'events',
        table_name: 'shared',
        table_location: 's3://warehouse/db/shared/',
        metadata_location: 's3://warehouse/db/shared/metadata.json',
      }],
      active: [{
        catalog_name: 'main',
        table_namespace: 'events',
        table_name: 'shared',
        metadata_location: 's3://warehouse/db/shared/metadata.json',
      }],
    });
    shared.guard.isSharedTableLocation = async () => true;
    assert.deepEqual(await shared.guard.locations(), []);

    const typed = makeGuard({ typedRecords: true });
    await typed.guard.locations();
    const activeQuery = typed.calls.find(({ sql }) =>
      sql.includes('FROM iceberg_tables AS t LEFT JOIN')
    );
    assert.match(activeQuery.sql, /t\.iceberg_type = 'TABLE'/);

  const emptyCache = makeGuard({
    active: [{
      catalog_name: 'main',
      table_namespace: 'events',
      table_name: 'stale',
      metadata_location: 's3://warehouse/db/stale/metadata.json',
      indexed_metadata_location: 's3://warehouse/db/stale/metadata.json',
      indexed_table_location: '',
    }],
  });
  await assert.rejects(emptyCache.guard.locations(), {
    icebergCode: 'INVALID_OPERATION',
  });
  },
);

test('checks referenced paths without treating the first path as a table root',
  async () => {
    const indexed = makeGuard({
      candidates: [{
        catalog_name: 'main',
        table_namespace: 'events',
        table_name: 'owner',
        table_location: 's3://warehouse/db/owner/',
        metadata_location: 's3://warehouse/db/owner/metadata.json',
      }],
    });

    await assert.rejects(
      indexed.guard.overlap(
        key,
        undefined,
        ['s3://warehouse/db/owner/data/file.parquet'],
        false,
      ),
      { icebergCode: 'INVALID_METADATA' },
    );
  },
);

test('skips stale location refreshes and accepts a root namespace', async () => {
  const activeMetadataLocation = 's3://warehouse/active/metadata.json';
  const activeMetadata = metadata('s3://warehouse/active/');
  const io = {
    async read() {
      return new TextEncoder().encode(stringifyIcebergJson(activeMetadata));
    },
  };
  const { pool } = database({
    active: [{
      catalog_name: 'main',
      table_namespace: 'events',
      table_name: 'active',
      metadata_location: activeMetadataLocation,
    }],
    refreshedMetadataLocation: 's3://warehouse/active/metadata-v2.json',
  });
  const guard = new TestPathGuard(pool, io);
  guard.isSharedTableLocation = async () => false;
  const writes = [];
  guard.writeTableLocation = async (...args) => writes.push(args);

  await guard.locations();
  assert.deepEqual(writes, []);

  const root = makeGuard();
  root.guard.namespacePropertiesForTable = async () => ({});
  root.guard.listNamespaceLocations = async () => [];
  root.guard.pointer = async () => undefined;
  assert.deepEqual(
    await root.guard.validate(
      metadata('s3://warehouse/table/'),
      ['main', '', 'current'],
    ),
    new Set(),
  );
});

test('snapshot paths tolerate expired history and reject corrupt history',
  async () => {
    const v1 = warehouse + 'old/metadata/v1.json';
    const v2 = warehouse + 'old/metadata/v2.json';
    const history = (file) => [{
      'metadata-file': file, 'timestamp-ms': 1,
    }];
    const previous = metadata();
    previous['metadata-log'] = history(v1);
    const path = warehouse + 'old/metadata/stats.puffin';
    const stats = [{
      'snapshot-id': 1n, 'file-size-in-bytes': 12n, 'statistics-path': path,
    }];
    previous['partition-statistics'] = stats;
    const current = metadata();
    current['metadata-log'] = history(v2);
    current['partition-statistics'] = stats;
    const check = (expired) => allowedTableSnapshotFiles({
      async read(location) {
        if (location === v2) {
          return Buffer.from(stringifyIcebergJson(previous));
        }
        assert.equal(location, v1);
        return expired();
      },
    }, warehouse, current, []);
    const missing = () => {
      throw Object.assign(new Error('expired'), { code: 'ENOENT' });
    };
    const allowed = await check(missing);
    assert.ok(allowed.has(locationIdentity(path)));
    await assert.rejects(check(() => Buffer.from('{')));
    await assert.rejects(check(() => { throw new Error('IO failure'); }),
      /IO failure/);
  });
