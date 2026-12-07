import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { describe, test } from 'node:test';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

const replacementSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    {
      id: 1,
      name: 'record_id',
      type: 'long',
      required: false,
    },
  ],
};

const namespace = () => [
  'conformance_' + randomUUID().replaceAll('-', ''),
];

const identifier = (namespace, name) => ({ namespace: [...namespace], name });
const isNotFound = (error) => error?.icebergCode === 'CATALOG_NOT_FOUND';
const isAlreadyExists = (error) =>
  error?.icebergCode === 'CATALOG_ALREADY_EXISTS';

function stable(values) {
  return [...values].sort((left, right) =>
    JSON.stringify(left).localeCompare(JSON.stringify(right)),
  );
}

function currentSchema(metadata) {
  return metadata.schemas?.find(
    (item) => item['schema-id'] === metadata['current-schema-id'],
  ) ?? metadata.schema;
}

function currentPartitionSpec(metadata) {
  return metadata['partition-specs']?.find(
    (item) => item['spec-id'] === metadata['default-spec-id'],
  ) ?? { fields: metadata['partition-spec'] ?? [] };
}

function currentSortOrder(metadata) {
  return metadata['sort-orders']?.find(
    (item) => item['order-id'] === metadata['default-sort-order-id'],
  ) ?? { fields: [] };
}

async function fixture(t, createCatalog) {
  const catalog = await createCatalog();
  const namespaces = [];
  const tables = [];
  const trackedTables = new Set();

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
    trackTable(table) {
      const key = JSON.stringify(table);
      if (!trackedTables.has(key)) {
        trackedTables.add(key);
        tables.push(table);
      }
    },
    async createNamespace(value, properties) {
      await catalog.createNamespace(value, properties);
      namespaces.push(value);
    },
    async createTable(table, settings = {}) {
      const created = await catalog.createTable(table, schema, settings);
      const key = JSON.stringify(table);
      if (!trackedTables.has(key)) {
        trackedTables.add(key);
        tables.push(table);
      }
      return created;
    },
    trackNamespace(value) {
      namespaces.push(value);
    },
  };
}

export function runCatalogSpecCases({
  name,
  createCatalog,
  skip,
  supportsNamespaceProperties = true,
  supportsNestedNamespaces = true,
  supportsVariant = true,
  supportsRegister = true,
  supportsUnregister = true,
}) {
  describe(name, { skip }, () => {
    test(
      'CreateNamespace is visible through list, exists, and load',
      async (t) => {
        const { catalog, createNamespace } = await fixture(t, createCatalog);
        const ns = namespace();

        await createNamespace(ns);

        assert.equal(await catalog.namespaceExists(ns), true);
        assert.ok(stable(await catalog.listNamespaces()).some(
          (item) => JSON.stringify(item) === JSON.stringify(ns),
        ));
        assert.equal(typeof await catalog.loadNamespace(ns), 'object');
      },
    );

    test(
      'CreateExistingNamespace reports a conflict and preserves it',
      async (t) => {
        const { catalog, createNamespace } = await fixture(t, createCatalog);
        const ns = namespace();
        await createNamespace(ns);

        await assert.rejects(catalog.createNamespace(ns), isAlreadyExists);
        assert.equal(await catalog.namespaceExists(ns), true);
      },
    );

    test(
      'Namespace properties update, remove, and report missing keys',
      { skip: !supportsNamespaceProperties },
      async (t) => {
        const { catalog, createNamespace } = await fixture(t, createCatalog);
        const ns = namespace();
        await createNamespace(ns, { owner: 'catalog-test', keep: 'yes' });

        const result = await catalog.updateNamespaceProperties(ns, {
          updates: { owner: 'updated', added: 'yes' },
          removals: ['keep', 'absent'],
        });
        const properties = await catalog.loadNamespace(ns);

        assert.deepEqual(stable(result.updated), ['added', 'owner']);
        assert.deepEqual(result.removed, ['keep']);
        if (result.missing != null) {
          assert.deepEqual(result.missing, ['absent']);
        }
        assert.equal(properties.owner, 'updated');
        assert.equal(properties.added, 'yes');
        assert.equal('keep' in properties, false);
      },
    );

    test(
      'Missing namespaces fail metadata, property, and child-list operations',
      async (t) => {
        const { catalog } = await fixture(t, createCatalog);
        const missing = namespace();

        assert.equal(await catalog.namespaceExists(missing), false);
        await assert.rejects(catalog.loadNamespace(missing), isNotFound);
        if (supportsNamespaceProperties) {
          await assert.rejects(
            catalog.updateNamespaceProperties(missing, { updates: { a: 'b' } }),
            isNotFound,
          );
        }
        await assert.rejects(catalog.listNamespaces(missing), isNotFound);
      },
    );

    test(
      'DropNamespace returns false for missing and removes an empty namespace',
      async (t) => {
        const { catalog, createNamespace } = await fixture(t, createCatalog);
        const ns = namespace();

        assert.equal(await catalog.dropNamespace(ns), false);
        await createNamespace(ns);
        assert.equal(await catalog.dropNamespace(ns), true);
        assert.equal(await catalog.namespaceExists(ns), false);
      },
    );

    test('A namespace containing a table cannot be dropped', async (t) => {
      const { catalog, createNamespace, createTable } =
        await fixture(t, createCatalog);
      const ns = namespace();
      const table = identifier(ns, 'records');

      await createNamespace(ns);
      await createTable(table);
      await assert.rejects(catalog.dropNamespace(ns));
      assert.equal(await catalog.namespaceExists(ns), true);
      assert.equal(await catalog.tableExists(table), true);
    });

    test(
      'ListNamespaces returns direct children for nested namespaces',
      { skip: !supportsNestedNamespaces },
      async (t) => {
        const { catalog, createNamespace } = await fixture(t, createCatalog);
        const parent = namespace();
        const child = [...parent, 'child'];
        const grandchild = [...child, 'grandchild'];

        await createNamespace(parent);
        await createNamespace(child);
        await createNamespace(grandchild);

        await assert.rejects(catalog.dropNamespace(parent));
        assert.deepEqual(stable(await catalog.listNamespaces(parent)), [child]);
        assert.deepEqual(
          stable(await catalog.listNamespaces(child)),
          [grandchild],
        );
        assert.ok((await catalog.listNamespaces()).some(
          (item) => JSON.stringify(item) === JSON.stringify(parent),
        ));
      },
    );

    test(
      'CreateTable round-trips schema, properties, partition spec, and order',
      async (t) => {
        const { catalog, createNamespace, trackTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'configured');
        const partitionSpec = {
          'spec-id': 0,
          fields: [{
            'source-id': 1,
            'field-id': 1000,
            name: 'id_bucket',
            transform: 'bucket[16]',
          }],
        };
        const sortOrder = {
        'order-id': 1,
          fields: [{
            'source-id': 1,
            transform: 'identity',
            direction: 'asc',
            'null-order': 'nulls-first',
          }],
        };

        await createNamespace(ns);
        trackTable(table);
        await catalog.createTable(table, schema, {
          properties: { owner: 'catalog-test' },
          partitionSpec,
          sortOrder,
        });

        const metadata = (await catalog.loadTable(table)).metadata;
        assert.deepEqual(currentSchema(metadata).fields, schema.fields);
        assert.equal(metadata.properties.owner, 'catalog-test');
        assert.deepEqual(
          currentPartitionSpec(metadata).fields,
          partitionSpec.fields,
        );
        assert.deepEqual(currentSortOrder(metadata).fields, sortOrder.fields);
      },
    );

    test(
      'CreateTableWithV3DefaultValues preserves both defaults',
      async (t) => {
        const { catalog, createNamespace, trackTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'defaults');
        const defaultSchema = {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', type: 'long', required: true },
            {
              id: 2,
              name: 'state',
              type: 'string',
              required: false,
              'initial-default': 'new',
              'write-default': 'new',
            },
          ],
        };

        await createNamespace(ns);
        trackTable(table);
        await catalog.createTable(table, defaultSchema, { formatVersion: 3 });

        const metadata = (await catalog.loadTable(table)).metadata;
        const state = currentSchema(metadata).fields.find(
          (field) => field.name === 'state',
        );
        assert.equal(metadata['format-version'], 3);
        assert.equal(state['initial-default'], 'new');
        assert.equal(state['write-default'], 'new');
      },
    );

    test(
      'CreateTableWithVariantColumn requires v3 and preserves the type',
      { skip: !supportsVariant },
      async (t) => {
        const { catalog, createNamespace, trackTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const invalid = identifier(ns, 'variant_v2');
        const valid = identifier(ns, 'variant_v3');
        const variantSchema = {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 1, name: 'id', type: 'long', required: true },
            { id: 2, name: 'payload', type: 'variant', required: false },
          ],
        };

        await createNamespace(ns);
        trackTable(invalid);
        await assert.rejects(
          catalog.createTable(invalid, variantSchema, { formatVersion: 2 }),
        );
        assert.equal(await catalog.tableExists(invalid), false);

        trackTable(valid);
        await catalog.createTable(valid, variantSchema, { formatVersion: 3 });
        const metadata = (await catalog.loadTable(valid)).metadata;
        assert.equal(currentSchema(metadata).fields[1].type, 'variant');
      },
    );

    test(
      'CreateExistingTable reports a conflict without replacing the table',
      async (t) => {
        const { catalog, createNamespace, createTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'records');
        await createNamespace(ns);
        const original = await createTable(table, {
          properties: { marker: 'original' },
        });

        await assert.rejects(
          catalog.createTable(table, schema, {
            properties: { marker: 'replacement' },
          }),
          isAlreadyExists,
        );

        const loaded = await catalog.loadTable(table);
        assert.equal(
          loaded.metadata['table-uuid'],
          original.metadata['table-uuid'],
        );
        assert.equal(loaded.metadata.properties.marker, 'original');
      },
    );

    test('LoadMissingTable returns not found', async (t) => {
      const { catalog, createNamespace } = await fixture(t, createCatalog);
      const ns = namespace();
      const table = identifier(ns, 'missing');
      await createNamespace(ns);

      assert.equal(await catalog.tableExists(table), false);
      await assert.rejects(catalog.loadTable(table), isNotFound);
    });

    test(
      'Table property updates add, replace, and remove properties',
      async (t) => {
        const { catalog, createNamespace, createTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'properties');
        await createNamespace(ns);
        await createTable(table, { properties: { owner: 'old', keep: 'yes' } });

        await catalog.updateProperties(
          table,
          { owner: 'new', added: 'yes' },
          ['keep'],
        );
        const properties = (await catalog.loadTable(table)).metadata.properties;

        assert.equal(properties.owner, 'new');
        assert.equal(properties.added, 'yes');
        assert.equal('keep' in properties, false);
      },
    );

    test(
      'UpdateTableSchema adds a field without changing existing fields',
      async (t) => {
        const { catalog, createNamespace, createTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'schema_update');
        await createNamespace(ns);
        await createTable(table);

        await catalog.updateSchema(table, (update) =>
          update.addColumn('data', 'string'),
        );
        const metadata = (await catalog.loadTable(table)).metadata;
        const fields = currentSchema(metadata).fields;
        const data = fields.find((field) => field.name === 'data');

        assert.deepEqual(fields.map((field) => field.name), ['id', 'data']);
        assert.equal(data.type, 'string');
        assert.ok(data.id > 1);
      },
    );

    test(
      'UpdateTablePartitionSpec makes the new default spec loadable',
      async (t) => {
        const { catalog, createNamespace, createTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'partition_update');
        await createNamespace(ns);
        await createTable(table);

        await catalog.updatePartitionSpec(table, [{
          'source-id': 1,
          name: 'id_bucket',
          transform: 'bucket[16]',
        }]);
        const fields = currentPartitionSpec(
          (await catalog.loadTable(table)).metadata,
        ).fields;

        assert.equal(fields.length, 1);
        assert.equal(fields[0]['source-id'], 1);
        assert.equal(fields[0].name, 'id_bucket');
        assert.equal(fields[0].transform, 'bucket[16]');
      },
    );

    test(
      'UpdateTableSortOrder makes the new default order loadable',
      async (t) => {
        const { catalog, createNamespace, createTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'sort_update');
        await createNamespace(ns);
        await createTable(table);

        await catalog.updateSortOrder(table, [{
          'source-id': 1,
          transform: 'identity',
          direction: 'asc',
          'null-order': 'nulls-first',
        }]);
        const fields = currentSortOrder(
          (await catalog.loadTable(table)).metadata,
        ).fields;

        assert.equal(fields.length, 1);
        assert.equal(fields[0]['source-id'], 1);
        assert.equal(fields[0].transform, 'identity');
        assert.equal(fields[0].direction, 'asc');
        assert.equal(fields[0]['null-order'], 'nulls-first');
      },
    );

    test(
      'RegisterTable preserves the metadata of an unlinked table',
      { skip: !supportsRegister },
      async (t) => {
        const { catalog, createNamespace, createTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'registered');
        await createNamespace(ns);
        const original = await createTable(table, {
          properties: { owner: 'catalog-test' },
        });
        const metadataLocation = original.metadataLocation;

        await assert.rejects(
          catalog.registerTable(table, metadataLocation),
          isAlreadyExists,
        );
        await catalog.dropTable(table);
        await catalog.registerTable(table, metadataLocation);

        const loaded = await catalog.loadTable(table);
        assert.equal(
          loaded.metadata['table-uuid'],
          original.metadata['table-uuid'],
        );
        assert.equal(loaded.metadata.properties.owner, 'catalog-test');
      },
    );

    test(
      'UnregisterTable removes the catalog entry and permits registration',
      { skip: !supportsUnregister },
      async (t) => {
        const { catalog, createNamespace, createTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'unregistered');
        await createNamespace(ns);
        const original = await createTable(table);
        const result = await catalog.unregisterTable(table);

        assert.equal(result.metadataLocation, original.metadataLocation);
        assert.equal(await catalog.tableExists(table), false);
        await assert.rejects(catalog.unregisterTable(table), isNotFound);
        await assert.rejects(
          catalog.updateProperties(table, { after_unregister: 'invalid' }),
          isNotFound,
        );

        await catalog.registerTable(table, result.metadataLocation);
        const loaded = await catalog.loadTable(table);
        assert.equal(
          loaded.metadata['table-uuid'],
          original.metadata['table-uuid'],
        );
      },
    );

    test(
      'RegisterTable reclaims earlier metadata under a new name after conflict',
      { skip: !supportsRegister || !supportsUnregister },
      async (t) => {
        const { catalog, createNamespace, createTable, trackTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const source = identifier(ns, 'source');
        const occupied = identifier(ns, 'occupied');
        const renamed = identifier(ns, 'renamed');
        await createNamespace(ns);
        const original = await createTable(source, {
          properties: { owner: 'original' },
        });
        const other = await createTable(occupied);
        await catalog.updateProperties(source, { owner: 'updated' }, []);
        const removed = await catalog.unregisterTable(source);
        assert.notEqual(removed.metadataLocation, original.metadataLocation);

        await assert.rejects(
          catalog.registerTable(occupied, original.metadataLocation),
          isAlreadyExists,
        );
        trackTable(renamed);
        await catalog.registerTable(renamed, original.metadataLocation);
        const restored = await catalog.loadTable(renamed);
        assert.equal(restored.metadataLocation, original.metadataLocation);
        assert.equal(restored.metadata['table-uuid'],
          original.metadata['table-uuid']);
        assert.equal(restored.metadata.properties.owner, 'original');
        assert.equal((await catalog.loadTable(occupied)).metadataLocation,
          other.metadataLocation);
      },
    );

    test(
      'CreateTransaction publishes table and metadata changes together',
      async (t) => {
        const { catalog, createNamespace, trackTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'created_transaction');
        await createNamespace(ns);
        trackTable(table);
        let visibleDuringWork;

        await catalog.createTransaction(table, schema, async (transaction) => {
          visibleDuringWork = await catalog.tableExists(table);
          await transaction.updateSchema((update) =>
            update.addColumn('data', 'string'),
          );
          await transaction.updateProperties({ transaction: 'committed' });
        });

        assert.equal(visibleDuringWork, false);
        const metadata = (await catalog.loadTable(table)).metadata;
        assert.deepEqual(
          currentSchema(metadata).fields.map((field) => field.name),
          ['id', 'data'],
        );
        assert.equal(metadata.properties.transaction, 'committed');
        assert.equal(await catalog.tableExists(table), true);
      },
    );

    test('CreateTransaction leaves no table when its work fails', async (t) => {
      const { catalog, createNamespace, trackTable } =
        await fixture(t, createCatalog);
      const ns = namespace();
      const table = identifier(ns, 'rolled_back_transaction');
      await createNamespace(ns);
      trackTable(table);

      await assert.rejects(
        catalog.createTransaction(table, schema, async (transaction) => {
          await transaction.updateProperties({ transaction: 'uncommitted' });
          throw new Error('abort transaction');
        }),
        /abort transaction/,
      );
      assert.equal(await catalog.tableExists(table), false);
    });

    test(
      'ReplaceTransaction keeps the old table visible until commit',
      async (t) => {
        const { catalog, createNamespace, createTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'replaced_transaction');
        await createNamespace(ns);
        const original = await createTable(table, {
          properties: { transaction: 'original' },
        });
        let visibleDuringWork;

        await catalog.replaceTransaction(
          table,
          replacementSchema,
          async (transaction) => {
            visibleDuringWork = await catalog.loadTable(table);
            await transaction.updateProperties({ transaction: 'replaced' });
          },
        );

        assert.equal(
          visibleDuringWork.metadata['table-uuid'],
          original.metadata['table-uuid'],
        );
        const metadata = (await catalog.loadTable(table)).metadata;
        assert.equal(currentSchema(metadata).fields[0].name, 'record_id');
        assert.equal(metadata.properties.transaction, 'replaced');
      },
    );

    test(
      'CreateOrReplaceTransaction supports both create and replace',
      async (t) => {
        const { catalog, createNamespace, trackTable } =
          await fixture(t, createCatalog);
        const ns = namespace();
        const table = identifier(ns, 'create_or_replace');
        await createNamespace(ns);
        trackTable(table);

        await catalog.createOrReplaceTransaction(table, schema, (transaction) =>
          transaction.updateProperties({ transaction: 'created' }),
        );
        assert.equal(
          (await catalog.loadTable(table)).metadata.properties.transaction,
          'created',
        );

        await catalog.createOrReplaceTransaction(
          table,
          replacementSchema,
          (transaction) =>
            transaction.updateProperties({ transaction: 'replaced' }),
        );
        const metadata = (await catalog.loadTable(table)).metadata;
        assert.equal(currentSchema(metadata).fields[0].name, 'record_id');
        assert.equal(metadata.properties.transaction, 'replaced');
      },
    );

    test('ReplaceTransaction requires an existing table', async (t) => {
      const { catalog, createNamespace, trackTable } =
        await fixture(t, createCatalog);
      const ns = namespace();
      const table = identifier(ns, 'missing_replacement');
      await createNamespace(ns);
      trackTable(table);

      await assert.rejects(
        catalog.replaceTransaction(table, schema, () => {}),
        isNotFound,
      );
      assert.equal(await catalog.tableExists(table), false);
    });
  });
}
