import assert from 'node:assert/strict';
import test from 'node:test';
import {
  cancelScheduledPurge,
  hasSharedPurgeMetadata,
  listDeletedTabularsOverlappingLocations,
} from '../../../dist/catalog/sql/postgres/tables/deleted-tabulars-helpers.js';

const row = {
  deleted_id: '11111111-2222-4333-8444-aabbeeffeedd',
  namespace_json: '["events"]',
  table_name: 'records',
  object_type: 'TABLE',
  metadata_location: 's3://warehouse/events/records/metadata/v1.json',
  table_location: 's3://warehouse/events/records/',
  deleted_at_ms: 1,
  expires_at_ms: 2,
};

test('queries deleted tabulars for overlapping locations', async () => {
  const calls = [];
  const pool = {
    async queryNamed(name, sql, values) {
      calls.push({ name, sql, values });
      return { rows: [row] };
    },
  };

  const result = await listDeletedTabularsOverlappingLocations(
    pool, 'main', { locations: ['s3://warehouse/events/records/'] },
  );

  assert.equal(result.length, 1);
  assert.deepEqual(result[0].identifier, {
    namespace: ['events'], name: 'records',
  });
  assert.equal(
    calls[0].name,
    'iceberg_deleted_tabulars_overlapping_locations_v1',
  );
  assert.match(calls[0].sql, /CROSS JOIN LATERAL/);
  assert.equal(calls[0].values[0], 'main');
  assert.equal(calls[0].values[3], 100_001);

  assert.equal(
    await listDeletedTabularsOverlappingLocations(
      pool, 'main', { locations: [] },
    ),
    undefined,
  );
  assert.equal(await listDeletedTabularsOverlappingLocations(
    pool, 'main', { locations: ['relative/path'] },
  ), undefined);
});

test('supports unnamed queries and honors cancellation around the query', async () => {
  const calls = [];
  const controller = new AbortController();
  const pool = {
    async query(sql, values) {
      calls.push({ sql, values });
      controller.abort(new Error('cancelled after query'));
      return { rows: [row] };
    },
  };
  await assert.rejects(listDeletedTabularsOverlappingLocations(
    pool,
    'main',
    {
      locations: ['s3://warehouse/events/records/'],
      signal: controller.signal,
    },
  ), /cancelled after query/);
  assert.equal(calls.length, 1);

  const alreadyAborted = new AbortController();
  alreadyAborted.abort(new Error('cancelled before query'));
  await assert.rejects(listDeletedTabularsOverlappingLocations(
    pool,
    'main',
    {
      locations: ['s3://warehouse/events/records/'],
      signal: alreadyAborted.signal,
    },
  ), /cancelled before query/);
});

test('detects shared metadata and skips unnecessary pointer scans', async () => {
  const calls = [];
  const client = {
    async query(sql, values) {
      calls.push({ sql, values });
      return { rows: [] };
    },
  };
  const references = (overrides = {}) => ({
    locations: ['s3://warehouse/metadata/v1.json'],
    remoteAliases: [],
    remoteAliasesComplete: true,
    remotePaths: [],
    checkLocal: false,
    shares: () => false,
    ...overrides,
  });

  assert.equal(await hasSharedPurgeMetadata(client, references()), false);
  assert.equal(calls.length, 1);
  assert.equal(await hasSharedPurgeMetadata(client, references({
    remoteAliasesComplete: false,
  })), false);
  assert.equal(calls.length, 2);

  const exact = {
    ...client,
    async query(sql, values) {
      calls.push({ sql, values });
      return sql.startsWith('SELECT 1 FROM iceberg_tables')
        ? { rows: [{ '?column?': 1 }] }
        : { rows: [] };
    },
  };
  assert.equal(
    await hasSharedPurgeMetadata(exact, references(), 'exclude'), true,
  );
});

test('scans pointer batches when metadata aliases are incomplete', async () => {
  const calls = [];
  const refs = {
    locations: [],
    remoteAliases: [],
    remoteAliasesComplete: false,
    remotePaths: ['s3://warehouse/'],
    checkLocal: true,
    shares: (rows) => rows.some((value) => value.shared === true),
  };
  const client = {
    async query(sql, values) {
      calls.push({ sql, values });
      if (sql.startsWith('FETCH')) {
        return { rows: [{ shared: true }] };
      }
      return { rows: [] };
    },
  };
  assert.equal(await hasSharedPurgeMetadata(client, refs), true);
  assert.ok(calls.some(({ sql }) => sql.startsWith('DECLARE')));
  assert.ok(calls.some(({ sql }) => sql.startsWith('FETCH FORWARD 128')));

  calls.length = 0;
  let fetchCount = 0;
  const fullBatch = {
    async query(sql, values) {
      calls.push({ sql, values });
      if (!sql.startsWith('FETCH')) {
        return { rows: [] };
      }
      fetchCount++;
      return fetchCount === 1
        ? { rows: Array(128).fill({}) }
        : { rows: [] };
    },
  };
  assert.equal(await hasSharedPurgeMetadata(fullBatch, refs), false);
  assert.ok(calls.some(({ sql }) => sql.startsWith('FETCH FORWARD 2048')));
});

test('cancels queued purge tasks for a restored table', async () => {
  let called;
  await cancelScheduledPurge({
    async query(sql, values) {
      called = { sql, values };
      return { rows: [], rowCount: 1 };
    },
  }, 'main', row.deleted_id, 50);

  assert.match(called.sql, /task_status = 'queued'/);
  assert.deepEqual(called.values, [
    50, 'main', 'deleted-tabular-purge:' + row.deleted_id,
  ]);
});
