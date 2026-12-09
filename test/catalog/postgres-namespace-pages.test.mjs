import assert from 'node:assert/strict';
import { test } from 'node:test';
import { postgresqlNamespacesPage } from
  '../../dist/catalog/sql/postgres/namespaces/page.js';

function makePool(rows, named = true) {
  const calls = [];
  const pool = {
    async query(query, values) {
      calls.push({ query, values });
      return { rows };
    },
  };
  if (named) {
    pool.queryNamed = async (name, query, values) => {
      calls.push({ name, query, values });
      return { rows };
    };
  }
  return { pool, calls };
}

function pageToken(scope, cursor) {
  return Buffer.from(JSON.stringify([scope, cursor])).toString('base64url');
}

test('pages nested PostgreSQL namespaces with hierarchy query cursors',
  async () => {
    const scope = JSON.stringify([
      'catalog', 'namespaces', 'analytics.daily',
    ]);
    const { pool, calls } = makePool([
      { name: 'bravo', parent_exists: true },
      { name: 'charlie', parent_exists: true },
    ]);
    const required = [];

    const page = await postgresqlNamespacesPage(
      pool,
      'catalog',
      ['analytics', 'daily'],
      { pageSize: 1, pageToken: pageToken(scope, 'alpha') },
      async () => true,
      async (name) => required.push(name),
    );

    assert.deepEqual(page.values, [['analytics', 'daily', 'bravo']]);
    assert.equal(
      JSON.parse(Buffer.from(page.nextPageToken, 'base64url'))[1],
      'bravo',
    );
    assert.match(calls[0].name, /_after_functions_hierarchy3$/);
    assert.match(calls[0].query, /UNION ALL/);
    assert.deepEqual(calls[0].values, [
      'catalog', 'analytics.daily', 'analytics', 'daily', 'alpha', 2,
    ]);
    assert.deepEqual(required, []);
  });

test('checks nested namespace existence and filters non-string names',
  async () => {
    const missing = makePool([{ name: null, parent_exists: false }], false);
    const required = [];
    await assert.rejects(
      postgresqlNamespacesPage(
        missing.pool,
        'catalog',
        ['missing'],
        { pageSize: 10, pageToken: '' },
        async () => false,
        async (name) => {
          required.push(name);
          throw new Error('missing namespace');
        },
      ),
      /missing namespace/,
    );
    assert.deepEqual(required, ['missing']);

    const existing = makePool([{ name: 42, parent_exists: true }], false);
    const page = await postgresqlNamespacesPage(
      existing.pool,
      'catalog',
      ['events'],
      { pageSize: 10, pageToken: '' },
      async () => false,
      async () => assert.fail('existing namespace should not be required'),
    );
    assert.deepEqual(page.values, []);
    assert.equal(existing.calls.length, 1);
  });

test('uses the namespace scan query for deeply nested names', async () => {
  const { pool, calls } = makePool([
    { name: 'leaf', parent_exists: true },
  ]);
  const parent = ['a', 'b', 'c', 'd', 'e'];
  const page = await postgresqlNamespacesPage(
    pool,
    'catalog',
    parent,
    { pageSize: 1, pageToken: '' },
    async () => false,
    async () => assert.fail('existing namespace should not be required'),
  );

  assert.deepEqual(page.values, [['a', 'b', 'c', 'd', 'e', 'leaf']]);
  assert.match(calls[0].query, /split_part\(name, '\.', \$4\)/);
  assert.match(calls[0].name, /_first_base_fallback6$/);
  assert.deepEqual(calls[0].values, [
    'catalog', 'a.b.c.d.e', 'a.b.c.d.e.%', 6, 2,
  ]);
});

test('walks root namespaces and scans after a root cursor for large pages',
  async () => {
    const rootScope = JSON.stringify(['catalog', 'namespaces', '']);
    const walk = makePool([
      { name: 'alpha' },
      { name: 'bravo' },
      { name: 'charlie' },
    ]);
    const first = await postgresqlNamespacesPage(
      walk.pool,
      'catalog',
      [],
      { pageSize: 2, pageToken: '' },
      async () => false,
      async () => assert.fail('root namespaces do not require a parent'),
    );
    assert.deepEqual(first.values, [['alpha'], ['bravo']]);
    assert.match(walk.calls[0].query, /WITH RECURSIVE root_names/);
    assert.match(walk.calls[0].name, /_first_base_walk$/);

    const scan = makePool([{ name: 'delta' }]);
    const later = await postgresqlNamespacesPage(
      scan.pool,
      'catalog',
      [],
      {
        pageSize: 1_001,
        pageToken: pageToken(rootScope, 'charlie'),
      },
      async () => true,
      async () => assert.fail('root namespaces do not require a parent'),
    );
    assert.deepEqual(later.values, [['delta']]);
    assert.match(scan.calls[0].query, /split_part\(table_namespace, '\.', 1\)/);
    assert.match(scan.calls[0].name, /_after_functions_scan$/);
    assert.deepEqual(scan.calls[0].values, ['catalog', 'charlie', 1_002]);
  });

test('rejects invalid page tokens and stops before querying on abort', async () => {
  const { pool, calls } = makePool([]);
  const hasFunctions = async () => false;
  const requireNamespace = async () => {};
  await assert.rejects(
    postgresqlNamespacesPage(
      pool,
      'catalog',
      ['events'],
      { pageSize: 1, pageToken: 'invalid' },
      hasFunctions,
      requireNamespace,
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    postgresqlNamespacesPage(
      pool,
      'catalog',
      [],
      { pageSize: 1, pageToken: '', signal: controller.signal },
      hasFunctions,
      requireNamespace,
    ),
  );
  assert.equal(calls.length, 0);
});
