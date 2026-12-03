import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PostgreSQLCatalogNamespaces } from
  '../../dist/catalog/sql/postgres/namespaces/index.js';

test('PostgreSQL namespace pages count Unicode characters in SQL', async () => {
  let query;
  const pool = {
    async query(sql, values) {
      query = { sql, values };
      return { rows: [{ name: 'abc' }] };
    },
  };
  const catalog = new PostgreSQLCatalogNamespaces(
    pool,
    'test',
    'file:///warehouse',
    false,
    false,
  );
  catalog.requireNamespace = async () => {};
  catalog.hasFunctionRelation = async () => false;

  const page = await catalog.listNamespacesPage(
    ['😀'], { pageSize: 1, pageToken: '' },
  );

  assert.deepEqual(page.values, [['😀', 'abc']]);
  assert.match(
    query.sql,
    /substring\(name from char_length\(\$2\) \+ 2\)/,
  );
  assert.deepEqual(query.values, ['test', '😀', '😀.%', 2]);
});
