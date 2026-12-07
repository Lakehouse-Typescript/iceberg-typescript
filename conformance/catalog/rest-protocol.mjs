import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { describe, test } from 'node:test';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function namespace() {
  return ['protocol_' + randomUUID().replaceAll('-', '')];
}

function hasStatus(status) {
  return (error) => error?.status === status;
}

export function runRestCatalogProtocolCases({ createCatalog }) {
  describe('REST catalog OpenAPI status cases', () => {
    test('CreateExistingNamespace returns HTTP 409', async (t) => {
      const catalog = await createCatalog();
      t.after(() => catalog.close());
      const ns = namespace();

      await catalog.createNamespace(ns);
      await assert.rejects(
        catalog.rawCatalog.createNamespace(ns),
        hasStatus(409),
      );
    });

    test('DropMissingNamespace returns HTTP 404', async (t) => {
      const catalog = await createCatalog();
      t.after(() => catalog.close());

      await assert.rejects(
        catalog.rawCatalog.dropNamespace(namespace()),
        hasStatus(404),
      );
    });

    test('DropNonEmptyNamespace returns HTTP 409', async (t) => {
      const catalog = await createCatalog();
      t.after(() => catalog.close());
      const ns = namespace();
      const table = { namespace: ns, name: 'records' };

      await catalog.createNamespace(ns);
      await catalog.createTable(table, schema);
      await assert.rejects(
        catalog.rawCatalog.dropNamespace(ns),
        hasStatus(409),
      );
    });

    test('CreateExistingTable returns HTTP 409', async (t) => {
      const catalog = await createCatalog();
      t.after(() => catalog.close());
      const ns = namespace();
      const table = { namespace: ns, name: 'records' };

      await catalog.createNamespace(ns);
      await catalog.createTable(table, schema);
      await assert.rejects(
        catalog.rawCatalog.createTable(table, schema),
        hasStatus(409),
      );
    });

    test('DropMissingTable returns HTTP 404', async (t) => {
      const catalog = await createCatalog();
      t.after(() => catalog.close());
      const ns = namespace();

      await catalog.createNamespace(ns);
      const response = await catalog.request(
        `/v1/namespaces/${ns[0]}/tables/missing`,
        { method: 'DELETE' },
      );
      assert.equal(response.status, 404);
      assert.equal((await response.json()).error.type, 'NoSuchTableException');
    });
  });
}
