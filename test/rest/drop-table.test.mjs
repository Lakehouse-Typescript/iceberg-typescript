import assert from 'node:assert/strict';
import test from 'node:test';
import { RestCatalogError } from '../../dist/catalog/errors.js';
import { dropTableIfPresent } from
  '../../dist/catalog/rest/catalog/drop-table.js';

test('reports whether a REST table drop found the table', async () => {
  assert.equal(await dropTableIfPresent(async () => {}), true);
  const missing = new RestCatalogError(404, 'NoSuchTableException', 'missing');
  assert.equal(await dropTableIfPresent(async () => { throw missing; }), false);
});

test('propagates REST errors that do not mean the table was absent', async () => {
  const missingNamespace = new RestCatalogError(
    404, 'NoSuchNamespaceException', 'missing namespace',
  );
  await assert.rejects(
    dropTableIfPresent(async () => { throw missingNamespace; }),
    (error) => error === missingNamespace,
  );
});
