import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { describe, test } from 'node:test';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function namespace() {
  return ['conformance_' + randomUUID().replaceAll('-', '')];
}

function identifier(namespace, name) {
  return { namespace: [...namespace], name };
}

function stableIdentifiers(identifiers) {
  return identifiers.toSorted((left, right) =>
    JSON.stringify(left).localeCompare(JSON.stringify(right)),
  );
}

function assertTables(actual, expected) {
  assert.deepEqual(stableIdentifiers(actual), stableIdentifiers(expected));
}

function tableUuid(table) {
  const uuid = table.metadata?.['table-uuid'];
  assert.equal(typeof uuid, 'string', 'table metadata should include its UUID');
  return uuid;
}

async function fixture(t, createCatalog) {
  const catalog = await createCatalog();
  const namespaces = [];
  const tables = [];

  t.after(async () => {
    for (const table of tables.toReversed()) {
      try {
        await catalog.dropTable(table);
      } catch {}
    }
    for (const value of namespaces.toReversed()) {
      try {
        await catalog.dropNamespace(value);
      } catch {}
    }
    await catalog.close?.();
  });

  return {
    catalog,
    async createNamespace(value) {
      await catalog.createNamespace(value);
      namespaces.push(value);
    },
    async createTable(table) {
      const created = await catalog.createTable(table, schema);
      tables.push(table);
      return created;
    },
    async renameTable(from, to) {
      await catalog.renameTable(from, to);
      tables.push(to);
    },
  };
}

const isNotFound = (error) => error?.icebergCode === 'CATALOG_NOT_FOUND';
const isAlreadyExists = (error) =>
  error?.icebergCode === 'CATALOG_ALREADY_EXISTS';
const isNotImplemented = (error) =>
  error?.icebergCode === 'UNSUPPORTED_FEATURE';

export function runCatalogLifecycleTests({
  name,
  createCatalog,
  supportsRenameTable = true,
  supportsCrossNamespaceRename = false,
  skip,
}) {
  describe(name, { skip }, () => {
    test('ListTables reflects creates and drops', async (t) => {
      const { catalog, createNamespace, createTable } =
        await fixture(t, createCatalog);
      const firstNamespace = namespace();
      const secondNamespace = namespace();
      const firstTable = identifier(firstNamespace, 'records');
      const secondTable = identifier(secondNamespace, 'records');
      const anotherFirstTable = identifier(firstNamespace, 'archive');

      await createNamespace(firstNamespace);
      await createNamespace(secondNamespace);
      assertTables(await catalog.listTables(firstNamespace), []);
      assertTables(await catalog.listTables(secondNamespace), []);

      await createTable(firstTable);
      assertTables(await catalog.listTables(firstNamespace), [firstTable]);

      await createTable(secondTable);
      assertTables(await catalog.listTables(secondNamespace), [secondTable]);
      assertTables(await catalog.listTables(firstNamespace), [firstTable]);

      await createTable(anotherFirstTable);
      assertTables(await catalog.listTables(firstNamespace), [
        firstTable,
        anotherFirstTable,
      ]);
      assertTables(await catalog.listTables(secondNamespace), [secondTable]);

      assert.equal(await catalog.dropTable(firstTable), true);
      assertTables(await catalog.listTables(firstNamespace), [
        anotherFirstTable,
      ]);
      assertTables(await catalog.listTables(secondNamespace), [secondTable]);

      assert.equal(await catalog.dropTable(anotherFirstTable), true);
      assertTables(await catalog.listTables(firstNamespace), []);
      assert.equal(await catalog.dropTable(secondTable), true);
      assertTables(await catalog.listTables(secondNamespace), []);
    });

    test('DropTable removes the table from lookup and listing', async (t) => {
      const { catalog, createNamespace, createTable } =
        await fixture(t, createCatalog);
      const ns = namespace();
      const table = identifier(ns, 'records');

      await createNamespace(ns);
      await createTable(table);

      assert.equal(await catalog.dropTable(table), true);
      assert.equal(await catalog.tableExists(table), false);
      await assert.rejects(catalog.loadTable(table), isNotFound);
      assert.deepEqual(await catalog.listTables(ns), []);
    });

    test('DropMissingTable returns false', async (t) => {
      const { catalog, createNamespace } = await fixture(t, createCatalog);
      const ns = namespace();

      await createNamespace(ns);
      assert.equal(await catalog.dropTable(identifier(ns, 'missing')), false);
    });

    if (supportsRenameTable) {
      test('RenameTable preserves the new identifier', async (t) => {
        const { catalog, createNamespace, createTable, renameTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const source = identifier(ns, 'records');
        const destination = identifier(ns, 'renamed');

        await createNamespace(ns);
        const created = await createTable(source);
        await renameTable(source, destination);

        assert.equal(await catalog.tableExists(source), false);
        assert.equal(await catalog.tableExists(destination), true);
        assertTables(await catalog.listTables(ns), [destination]);
        const loaded = await catalog.loadTable(destination);
        assert.equal(tableUuid(loaded), tableUuid(created));
        assert.equal(loaded.metadataLocation, created.metadataLocation);
      });

      test('RenameTableToExisting preserves both tables', async (t) => {
        const { catalog, createNamespace, createTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const source = identifier(ns, 'records');
        const destination = identifier(ns, 'existing');

        await createNamespace(ns);
        const createdSource = await createTable(source);
        const createdDestination = await createTable(destination);

        await assert.rejects(
          catalog.renameTable(source, destination),
          isAlreadyExists,
        );

        const loadedSource = await catalog.loadTable(source);
        const loadedDestination = await catalog.loadTable(destination);
        assert.equal(tableUuid(loadedSource), tableUuid(createdSource));
        assert.equal(
          tableUuid(loadedDestination),
          tableUuid(createdDestination),
        );
        assert.notEqual(tableUuid(loadedSource), tableUuid(loadedDestination));
      });

      test('RenameMissingTable reports a missing source', async (t) => {
        const { catalog, createNamespace } = await fixture(t, createCatalog);
        const ns = namespace();
        const source = identifier(ns, 'missing');
        const destination = identifier(ns, 'renamed');

        await createNamespace(ns);
        await assert.rejects(
          catalog.renameTable(source, destination),
          isNotFound,
        );
        assert.equal(await catalog.tableExists(destination), false);
      });

      if (supportsCrossNamespaceRename) {
        test('RenameTableAcrossNamespaces updates both listings', async (t) => {
          const { catalog, createNamespace, createTable, renameTable } =
            await fixture(t, () => createCatalog({
              allowCrossNamespaceRegistration: true,
            }));
          const sourceNamespace = namespace();
          const destinationNamespace = namespace();
          const source = identifier(sourceNamespace, 'records');
          const destination = identifier(destinationNamespace, 'renamed');

          await createNamespace(sourceNamespace);
          await createNamespace(destinationNamespace);
          const created = await createTable(source);
          await renameTable(source, destination);

          assertTables(await catalog.listTables(sourceNamespace), []);
          assertTables(await catalog.listTables(destinationNamespace), [
            destination,
          ]);
          const loaded = await catalog.loadTable(destination);
          assert.equal(tableUuid(loaded), tableUuid(created));
        });
      }
    } else {
      test('RenameTableNotSupported leaves the source table in place',
        async (t) => {
          const { catalog, createNamespace, createTable } =
            await fixture(t, createCatalog);
          const ns = namespace();
          const source = identifier(ns, 'records');

          await createNamespace(ns);
          await createTable(source);
          await assert.rejects(
            catalog.renameTable(source, identifier(ns, 'renamed')),
            isNotImplemented,
          );
          assert.equal(await catalog.tableExists(source), true);
        });
    }
  });
}
