import assert from 'node:assert/strict';
import test from 'node:test';
import {
  assertPostgresCleanupClaims,
  initializePostgresCleanup,
  postgresCleanupExists,
  postgresCleanupQueue,
  queuePostgresMetadataCleanup,
  transaction,
} from '../../../dist/catalog/sql/postgres/database.js';
import { runWithCatalogChangeEventContext } from
  '../../../dist/catalog/sql/events/context.js';

function database(respond = async () => ({ rows: [], rowCount: null })) {
  const calls = [];
  let released;
  const query = async (sql, values = []) => {
    calls.push({ sql, values });
    return await respond(sql, values);
  };
  const client = {
    query,
    release(destroy) {
      released = destroy;
    },
  };
  return {
    calls,
    client,
    get released() { return released; },
    pool: { query, async connect() { return client; } },
  };
}

test('runs PostgreSQL transactions with event context and rollback paths',
  async () => {
    const db = database();
    const result = await runWithCatalogChangeEventContext({
      principal: { id: 'user:42' },
      request: { id: 'request-1', method: 'POST', path: '/tables' },
    }, () => transaction(db.pool, async () => 'committed'));
    assert.equal(result, 'committed');
    assert.equal(db.released, false);
    const context = db.calls.find(({ sql }) => sql.includes('set_config'));
    assert.deepEqual(context.values, [
      'user:42', 'request-1', 'POST', '/tables',
    ]);

    const failedWork = database();
    await assert.rejects(transaction(failedWork.pool, async () => {
      throw new Error('work failed');
    }), /work failed/);
    assert.ok(failedWork.calls.some(({ sql }) => sql === 'ROLLBACK'));
    assert.equal(failedWork.released, false);

    const failedRollback = database(async (sql) => {
      if (sql === 'ROLLBACK') {
        throw new Error('rollback failed');
      }
      return { rows: [], rowCount: null };
    });
    await assert.rejects(transaction(failedRollback.pool, async () => {
      throw new Error('work failed');
    }), /work failed/);
    assert.equal(failedRollback.released, true);

    const unknownCommit = database(async (sql) => {
      if (sql === 'COMMIT') {
        throw new Error('connection lost');
      }
      return { rows: [], rowCount: null };
    });
    await assert.rejects(transaction(
      unknownCommit.pool,
      async () => 'result',
      () => new Error('outcome unknown'),
    ), /outcome unknown/);
    assert.equal(unknownCommit.released, true);
    assert.equal(
      unknownCommit.calls.some(({ sql }) => sql === 'ROLLBACK'), false,
    );

    const aborted = new AbortController();
    aborted.abort(new Error('cancelled before connect'));
    let connected = false;
    await assert.rejects(transaction(
      {
        async connect() {
          connected = true;
          return failedWork.client;
        },
      },
      async () => undefined,
      undefined,
      aborted.signal,
    ), /cancelled before connect/);
    assert.equal(connected, false);

    const duringWork = new AbortController();
    const abortedWork = database();
    await assert.rejects(transaction(
      abortedWork.pool,
      async () => {
        duringWork.abort(new Error('cancelled during work'));
      },
      undefined,
      duringWork.signal,
    ), /cancelled during work/);
    assert.ok(abortedWork.calls.some(({ sql }) => sql === 'ROLLBACK'));
  });

test('initializes and checks PostgreSQL metadata cleanup claims', async () => {
  const managed = database(async (sql) => {
    if (sql.includes('quote_ident(ns.nspname)')) {
      return { rows: [{ schema: 'catalog' }], rowCount: null };
    }
    if (sql.includes('AS managed')) {
      return { rows: [{ managed: true }], rowCount: null };
    }
    return { rows: [], rowCount: null };
  });
  await initializePostgresCleanup(managed.client);
  assert.ok(managed.calls.some(({ sql }) => sql.startsWith('LOCK TABLE')));
  assert.ok(managed.calls.some(({ sql }) => sql.startsWith('CREATE TABLE')));
  assert.equal(await postgresCleanupExists(managed.client), true);

  const missingSchema = database(async (sql) => sql.includes('quote_ident')
    ? { rows: [], rowCount: null }
    : { rows: [], rowCount: null });
  await assert.rejects(initializePostgresCleanup(missingSchema.client), {
    icebergCode: 'INVALID_OPERATION',
  });

  const shadowed = database(async (sql) => {
    if (sql.includes('quote_ident')) {
      return { rows: [{ schema: 'catalog' }], rowCount: null };
    }
    return { rows: [{ managed: false }], rowCount: null };
  });
  await assert.rejects(initializePostgresCleanup(shadowed.client), {
    icebergCode: 'INVALID_OPERATION',
  });

  const claims = database(async () => ({ rows: [], rowCount: 0 }));
  await assertPostgresCleanupClaims(claims.client, new Set());
  assert.equal(claims.calls.length, 0);
  await assertPostgresCleanupClaims(claims.client, new Set(['a', 'b']));
  assert.deepEqual(claims.calls[0].values, [['a', 'b']]);
  await assert.rejects(assertPostgresCleanupClaims({
    async query() { return { rows: [], rowCount: 1 }; },
  }, new Set(['a'])), { icebergCode: 'COMMIT_CONFLICT' });
});

test('queues metadata cleanup candidates and processes cleanup jobs', async () => {
  const db = database(async (sql) => {
    if (sql.startsWith('SELECT object_key')) {
      return {
        rows: [{
          object_key: 's3://warehouse/meta.json',
          location: 's3://warehouse/meta.json',
          table_uuid: null,
          table_location: 's3://warehouse/table',
          version: 'etag',
          modified_ms: 12,
        }],
        rowCount: null,
      };
    }
    if (sql.startsWith('SELECT metadata_location')) {
      return {
        rows: [{
          metadata_location: 's3://warehouse/meta.json',
          previous_metadata_location: null,
          iceberg_type: 'TABLE',
        }],
        rowCount: null,
      };
    }
    if (sql.startsWith('UPDATE iceberg_metadata_cleanup SET version')) {
      return { rows: [], rowCount: 1 };
    }
    return { rows: [], rowCount: null };
  });

  await queuePostgresMetadataCleanup(db.client, [[
    'key', 'main', 's3://warehouse/meta.json', null, 's3://warehouse/table',
  ]]);
  assert.match(db.calls[0].sql, /VALUES \(\$1, \$2, \$3, \$4, \$5\)/);
  assert.equal(db.calls[0].values.length, 5);

  const queue = postgresCleanupQueue(db.pool, 'main');
  const jobs = await queue.jobs(10);
  assert.equal(jobs[0].file.version, 'etag');
  const pointers = await queue.pointers();
  assert.deepEqual(pointers, [{
    location: 's3://warehouse/meta.json',
    previous: null,
    table: true,
  }]);
  assert.equal(await queue.claim('key', {
    path: 's3://warehouse/meta.json', version: 'etag', lastModifiedMs: 12,
  }, pointers), true);
  assert.equal(await queue.claim('key', {
    path: 's3://warehouse/meta.json', version: 'etag', lastModifiedMs: 12,
  }, []), false);
  await queue.complete('key');
  await queue.defer('key');
  assert.ok(db.calls.some(({ sql }) =>
    sql.startsWith('UPDATE iceberg_metadata_cleanup SET complete')
  ));
  assert.ok(db.calls.some(({ sql }) =>
    sql.startsWith('UPDATE iceberg_metadata_cleanup SET retry_after')
  ));
});
