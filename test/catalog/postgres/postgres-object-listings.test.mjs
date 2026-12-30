import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PostgreSQLCatalogObjectListings } from
  '../../../dist/catalog/sql/postgres/catalog/object-listings.js';

function catalog({ responses = [], functions = true, views = true } = {}) {
  const calls = [];
  const pool = {
    async query(sql, values) {
      calls.push({ sql, values });
      return responses.shift() ?? { rows: [] };
    },
  };
  const value = new PostgreSQLCatalogObjectListings(
    pool,
    'main',
    'file:///warehouse',
    false,
    false,
  );
  const namespaces = [];
  value.requireNamespace = async (_client, namespace) => {
    namespaces.push(namespace);
    if (namespace === 'missing') {
      throw new Error('missing namespace');
    }
  };
  value.requireViewSupport = async () => {
    if (!views) {
      throw new Error('view support is disabled');
    }
  };
  value.hasFunctionRelation = async () => functions;
  return { value, calls, namespaces };
}

test('lists PostgreSQL tables and discards the empty namespace join row',
  async () => {
    const { value, calls } = catalog({
      responses: [{
        rows: [
          { table_name: 'events', namespace_exists: true },
          { table_name: null, namespace_exists: true },
          { table_name: 'metrics', namespace_exists: true },
        ],
      }],
    });
    const namespace = ['analytics', 'daily'];

    assert.deepEqual(await value.listTables(namespace), [
      { namespace, name: 'events' },
      { namespace, name: 'metrics' },
    ]);
    assert.match(calls[0].sql, /table_namespace LIKE \$3 ESCAPE '!'/);
    assert.deepEqual(calls[0].values, [
      'main', 'analytics.daily', 'analytics.daily.%',
    ]);
  });

test('requires a missing namespace after an empty listing', async () => {
  const { value, calls, namespaces } = catalog({
    responses: [{ rows: [{ table_name: null, namespace_exists: false }] }],
  });

  await assert.rejects(value.listTables(['missing']), /missing namespace/);
  assert.deepEqual(namespaces, ['missing']);
  assert.equal(calls.length, 1);
});

test('accepts an existing namespace with no objects', async () => {
  const { value, namespaces } = catalog({
    responses: [{ rows: [{ table_name: null, namespace_exists: false }] }],
  });

  assert.deepEqual(await value.listTables(['events']), []);
  assert.deepEqual(namespaces, ['events']);
});

test('accepts an existing namespace with an empty page', async () => {
  const { value, namespaces } = catalog({
    responses: [{ rows: [{ table_name: null, namespace_exists: false }] }],
  });

  assert.deepEqual(
    await value.listTablesPage(['events'], { pageSize: 1, pageToken: '' }),
    { values: [], nextPageToken: null },
  );
  assert.deepEqual(namespaces, ['events']);
});

test('pages through PostgreSQL tables with a scoped continuation token',
  async () => {
    const { value, calls } = catalog({
      responses: [
        { rows: [
          { table_name: 'a', namespace_exists: true },
          { table_name: 'b', namespace_exists: true },
        ] },
        { rows: [{ table_name: 'b', namespace_exists: true }] },
      ],
    });
    const first = await value.listTablesPage(['events'], {
      pageSize: 1,
      pageToken: '',
    });

    assert.deepEqual(first.values, [{ namespace: ['events'], name: 'a' }]);
    assert.equal(typeof first.nextPageToken, 'string');
    assert.match(calls[0].sql, /LIMIT \$5/);
    assert.deepEqual(calls[0].values, ['main', 'events', 'events.%', '', 2]);

    const second = await value.listTablesPage(['events'], {
      pageSize: 1,
      pageToken: first.nextPageToken,
    });
    assert.deepEqual(second.values, [{ namespace: ['events'], name: 'b' }]);
    assert.equal(second.nextPageToken, null);
    assert.equal(calls[1].values[3], 'a');
  });

test('checks namespace existence before returning a bad page token', async () => {
  const { value, namespaces } = catalog();

  await assert.rejects(
    value.listTablesPage(['events'], { pageSize: 1, pageToken: 'bad' }),
  );
  assert.deepEqual(namespaces, ['events']);
});

test('skips function queries when the optional function relation is absent',
  async () => {
    const { value, calls, namespaces } = catalog({ functions: false });

    assert.deepEqual(await value.listFunctions(['events']), []);
    assert.deepEqual(
      await Array.fromAsync(value.iterateFunctions(['events'])),
      [],
    );
    assert.equal(calls.length, 0);
    assert.deepEqual(namespaces, ['events', 'events']);
  });

test('lists views, validates view support, and parses catalog-wide names',
  async () => {
    const { value, calls } = catalog({
      responses: [
        { rows: [{ table_name: 'summary', namespace_exists: true }] },
        { rows: [{ table_name: 'page-view', namespace_exists: true }] },
        { rows: [
          { table_namespace: 'sales.daily', table_name: 'overview' },
          { table_namespace: '', table_name: 'root-view' },
        ] },
      ],
    });

    assert.deepEqual(await value.listViews(['sales']), [
      { namespace: ['sales'], name: 'summary' },
    ]);
    assert.deepEqual(
      await value.listViewsPage(['sales'], {
        pageSize: 1,
        pageToken: '',
      }),
      {
        values: [{ namespace: ['sales'], name: 'page-view' }],
        nextPageToken: null,
      },
    );
    assert.deepEqual(await value.listViewsAcrossCatalog(), [
      { namespace: ['sales', 'daily'], name: 'overview' },
      { namespace: [], name: 'root-view' },
    ]);
    assert.match(calls[0].sql, /iceberg_type = 'VIEW'/);
    assert.match(calls[2].sql, /ORDER BY table_namespace, table_name/);
  });

test('iterates tables and views through their page methods', async () => {
  const tables = catalog({
    responses: [{
      rows: [{ table_name: 'events', namespace_exists: true }],
    }],
  });
  const views = catalog({
    responses: [{
      rows: [{ table_name: 'summary', namespace_exists: true }],
    }],
  });

  assert.deepEqual(
    await Array.fromAsync(tables.value.iterateTables(['events'])),
    [{ namespace: ['events'], name: 'events' }],
  );
  assert.deepEqual(
    await Array.fromAsync(views.value.iterateViews(['events'])),
    [{ namespace: ['events'], name: 'summary' }],
  );
});

test('rejects view listing when the catalog lacks view support', async () => {
  const { value, calls } = catalog({ views: false });

  await assert.rejects(value.listViews(['sales']), /view support is disabled/);
  assert.equal(calls.length, 0);
});

test('lists root namespaces and applies an abort signal to page reads',
  async () => {
    const { value, calls } = catalog({
      responses: [
        { rows: [{ table_name: null, namespace_exists: true }] },
        { rows: [{ table_name: 'events', namespace_exists: true }] },
      ],
    });
    const root = await value.listTablesPage([], {
      pageSize: 2,
      pageToken: '',
    });

    assert.deepEqual(root.values, []);
    assert.match(calls[0].sql, /SELECT TRUE AS found/);
    const signal = new AbortController().signal;
    const page = await value.listTablesPage(['events'], {
      pageSize: 2,
      pageToken: '',
      signal,
    });
    assert.deepEqual(page.values, [{ namespace: ['events'], name: 'events' }]);

    const aborted = new AbortController();
    aborted.abort();
    await assert.rejects(
      value.listTablesPage(['events'], {
        pageSize: 2,
        pageToken: '',
        signal: aborted.signal,
      }),
    );
    assert.equal(calls.length, 2);
  });
