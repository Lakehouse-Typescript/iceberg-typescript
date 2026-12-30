import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PostgreSQLCatalogNamespaces } from
  '../../../dist/catalog/sql/postgres/namespaces/index.js';
import { metastoreLocation } from
  '../../../dist/catalog/sql/locations/base.js';

function database() {
  const properties = new Map();
  const objects = new Set();
  const functions = new Set();
  const calls = [];
  let functionRelation = false;
  let recordType = false;
  const rows = (items = [], rowCount = items.length) => ({
    rows: items,
    rowCount,
  });
  const putProperties = (namespace, source) => {
    let target = properties.get(namespace);
    if (!target) {
      target = new Map();
      properties.set(namespace, target);
    }
    for (const [key, value] of Object.entries(source)) {
      target.set(key, value);
    }
  };
  const namespaceItems = () => new Set([
    ...properties.keys(),
    ...objects,
    ...(functionRelation ? functions : []),
  ]);
  const namespaceExists = (namespace) =>
    [...namespaceItems()].some((item) =>
      item === namespace || item.startsWith(namespace + '.'),
    );
  const namespaceHasChildren = (namespace) =>
    [...namespaceItems()].some((item) => item.startsWith(namespace + '.'));
  const namespaceHasObjects = (namespace) =>
    objects.has(namespace) || (functionRelation && functions.has(namespace));
  async function query(sql, values = []) {
    calls.push({ sql, values });
    if (['BEGIN', 'COMMIT', 'ROLLBACK'].includes(sql)) {
      return rows();
    }
    if (sql.startsWith('SELECT pg_advisory_xact_lock')) {
      return rows();
    }
    if (sql.includes('to_regclass($1) IS NOT NULL AS ready')) {
      return rows([{ ready: functionRelation }]);
    }
    if (sql.startsWith('SELECT 1 FROM pg_attribute')) {
      return rows(recordType ? [{ one: 1 }] : []);
    }
    if (sql.startsWith('LOCK TABLE iceberg_tables')) {
      return rows();
    }
    if (sql.includes('namespace_presence AS (')) {
      const namespace = values[1];
      const found = namespaceExists(namespace);
      if (sql.includes('), inserted AS (')) {
        if (!found) {
          putProperties(namespace, JSON.parse(values[3]));
        }
        return rows([{ namespace_exists: found, inserted: !found }]);
      }
      if (sql.includes('), updated AS (')) {
        if (found) {
          putProperties(namespace, JSON.parse(values[3]));
        }
        return rows([{ namespace_exists: found, updated: found }]);
      }
      if (sql.includes('), checks AS (')) {
        const hasChildren = namespaceHasChildren(namespace);
        const hasObjects = namespaceHasObjects(namespace);
        const dropped = found && !hasChildren && !hasObjects &&
          properties.delete(namespace);
        return rows([{
          namespace_exists: found,
          has_children: hasChildren,
          has_objects: hasObjects,
          dropped,
        }]);
      }
    }
    if (sql.startsWith('ALTER TABLE iceberg_tables ADD COLUMN')) {
      recordType = true;
      return rows();
    }
    if (sql.startsWith('SELECT table_namespace AS name FROM iceberg_tables')) {
      const parent = values[1];
      const names = new Set([
        ...properties.keys(),
        ...objects,
        ...(functionRelation ? functions : []),
      ]);
      const matches = [...names].filter((name) =>
        !parent || name === parent || name.startsWith(parent + '.'),
      ).sort().map((name) => ({ name }));
      return rows(sql.includes('LIMIT 1') ? matches.slice(0, 1) : matches);
    }
    if (sql.startsWith('SELECT namespace, property_value FROM') &&
        sql.includes("property_key = 'location' ORDER BY namespace")) {
      const locations = [...properties].flatMap(([namespace, values]) => {
        const property = values.get('location');
        return property === undefined ? [] : [{
          namespace,
          property_value: property,
        }];
      }).sort((left, right) => left.namespace.localeCompare(right.namespace));
      return rows(
        values.length > 1 ? locations.slice(0, values[1]) : locations,
      );
    }
    if (sql.startsWith('SELECT namespace, property_value FROM') &&
        sql.includes("property_key = 'location'")) {
      return rows([...properties].flatMap(([namespace, values]) => {
        const property = values.get('location');
        return property === undefined ? [] : [{
          namespace,
          property_value: property,
        }];
      }));
    }
    if (sql.startsWith('SELECT property_key, property_value FROM')) {
      const valuesForNamespace = properties.get(values[1]);
      return rows(valuesForNamespace
        ? [...valuesForNamespace].map(([propertyKey, propertyValue]) => ({
          property_key: propertyKey,
          property_value: propertyValue,
        }))
        : []);
    }
    if (sql.startsWith('INSERT INTO iceberg_namespace_properties')) {
      putProperties(values[1], JSON.parse(values[2]));
      return rows();
    }
    if (sql.startsWith('DELETE FROM iceberg_namespace_properties') &&
        sql.includes('property_key = ANY')) {
      const target = properties.get(values[1]);
      const removed = [];
      for (const key of values[2]) {
        if (target?.delete(key)) {
          removed.push({ property_key: key });
        }
      }
      return rows(removed);
    }
    if (sql.startsWith('SELECT 1 FROM iceberg_tables WHERE')) {
      const found = objects.has(values[1]);
      return rows(found ? [{ one: 1 }] : []);
    }
    if (sql.startsWith('SELECT 1 FROM iceberg_functions')) {
      const found = functions.has(values[1]);
      return rows(found ? [{ one: 1 }] : []);
    }
    if (sql.startsWith('DELETE FROM iceberg_namespace_properties')) {
      const removed = properties.delete(values[1]);
      return rows([], Number(removed));
    }
    throw new Error(`Unexpected PostgreSQL test query: ${sql}`);
  }
  const client = { query, release() {} };
  const pool = { query, async connect() { return client; } };
  const catalog = new PostgreSQLCatalogNamespaces(
    pool,
    'test',
    'file:///warehouse',
    false,
    false,
  );
  return {
    calls,
    catalog,
    client,
    functions,
    objects,
    pool,
    properties,
    setFunctionRelation(value) { functionRelation = value; },
    setRecordType(value) { recordType = value; },
  };
}

test('PostgreSQL namespaces create, list, update, and drop nested namespaces',
  async () => {
    const { catalog, properties } = database();
    assert.equal(await catalog.namespaceExists([]), true);
    await catalog.createNamespace(['team'], {
      location: 's3://lake/custom/team',
      owner: 'analytics',
    });
    await catalog.createNamespace(['team', 'events'], { owner: 'storage' });
    await assert.rejects(
      catalog.createNamespace(['team']),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );
    assert.equal(await catalog.namespaceExists(['team', 'events']), true);
    assert.equal(await catalog.namespaceExists(['missing']), false);
    assert.deepEqual(await catalog.loadNamespace(['team']), {
      location: 's3://lake/custom/team',
      owner: 'analytics',
    });
    assert.deepEqual(await catalog.listNamespaces(['team']), [
      ['team', 'events'],
    ]);
    assert.deepEqual(await catalog.listNamespaceLocations(), [
      { namespace: ['team'], location: 's3://lake/custom/team' },
      {
        namespace: ['team', 'events'],
        location: metastoreLocation('file:///warehouse', 'team', 'events'),
      },
    ]);
    assert.deepEqual(await catalog.listNamespaceLocationProperties(), [
      { namespace: ['team'], location: 's3://lake/custom/team' },
    ]);

    assert.deepEqual(await catalog.updateNamespaceProperties(['team'], {
      updates: { owner: 'warehouse', region: 'west' },
      removals: ['missing'],
    }), {
      updated: ['owner', 'region'],
      removed: [],
      missing: ['missing'],
    });
    assert.equal(properties.get('team').get('owner'), 'warehouse');
    assert.deepEqual(await catalog.updateNamespaceProperties(['team'], {
      removals: ['owner', 'missing'],
    }), {
      updated: [],
      removed: ['owner'],
      missing: ['missing'],
    });
    await assert.rejects(
      catalog.updateNamespaceProperties(['team'], { removals: ['exists'] }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      catalog.updateNamespaceProperties(['team'], {
        updates: { owner: 'duplicate' },
        removals: ['owner'],
      }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(catalog.dropNamespace([]), {
      icebergCode: 'INVALID_OPERATION',
    });
    await assert.rejects(catalog.dropNamespace(['team']), {
      icebergCode: 'NAMESPACE_NOT_EMPTY',
    });
    assert.equal(await catalog.dropNamespace(['team', 'events']), true);
    assert.equal(await catalog.dropNamespace(['team']), true);
    assert.equal(await catalog.dropNamespace(['team']), false);
    await assert.rejects(catalog.loadNamespace(['missing']), {
      icebergCode: 'CATALOG_NOT_FOUND',
    });
  },
);

test('lists bounded namespace locations and loads namespaces from tables',
  async () => {
    const emptyCatalog = database().catalog;
    assert.deepEqual(await emptyCatalog.listNamespaceLocations(), []);

    const { catalog, objects } = database();
    objects.add('');
    objects.add('external');
    assert.deepEqual(await catalog.loadNamespace(['external']), {
      location: metastoreLocation('file:///warehouse', 'external'),
    });

    await catalog.createNamespace(['first'], { location: 'file:///first' });
    await catalog.createNamespace(['second'], { location: 'file:///second' });
    const signal = new AbortController().signal;
    assert.equal((await catalog.listNamespaceLocations({
      limit: 1,
      signal,
    })).length, 1);
    assert.equal((await catalog.listNamespaceLocationProperties({
      limit: 1,
      signal,
    })).length, 1);
    await assert.rejects(catalog.listNamespaces(['missing']), {
      icebergCode: 'CATALOG_NOT_FOUND',
    });
  },
);

test('refuses to drop namespaces that still contain functions', async () => {
  const { catalog, functions, setFunctionRelation } = database();
  setFunctionRelation(true);
  functions.add('functions');
  assert.equal(await catalog.namespaceExists(['functions']), true);
  await assert.rejects(catalog.dropNamespace(['functions']), {
    icebergCode: 'NAMESPACE_NOT_EMPTY',
  });
});

test('checks namespace cancellation before and during creation', async () => {
  const first = database();
  const alreadyAborted = new AbortController();
  alreadyAborted.abort();
  await assert.rejects(
    first.catalog.createNamespace(['cancelled'], {}, {
      signal: alreadyAborted.signal,
    }),
    { name: 'AbortError' },
  );

  const second = database();
  const controller = new AbortController();
  const query = second.client.query;
  second.client.query = async (sql, values) => {
    const result = await query(sql, values);
    if (sql.includes('namespace_presence AS (')) {
      controller.abort();
    }
    return result;
  };
  await assert.rejects(
    second.catalog.createNamespace(['cancelled'], {}, {
      signal: controller.signal,
    }),
    { name: 'AbortError' },
  );
  assert.ok(second.calls.some(({ sql }) =>
    sql.includes('namespace_lock AS MATERIALIZED')));
});

test('uses permissive namespace properties for missing and table namespaces',
  async () => {
    const { objects, pool } = database();
    class ExposedNamespaces extends PostgreSQLCatalogNamespaces {
      propertiesFor(namespace) {
        return this.namespacePropertiesForTable(namespace);
      }
    }
    const catalog = new ExposedNamespaces(
      pool,
      'test',
      'file:///warehouse',
      false,
      false,
    );
    assert.deepEqual(await catalog.propertiesFor(['missing']), {});

    objects.add('external');
    assert.deepEqual(await catalog.propertiesFor(['external']), {
      location: metastoreLocation('file:///warehouse', 'external'),
    });
  },
);

test(
  'uses shared namespace locks and maps uncertain local commits',
  async () => {
  const { calls, client, pool } = database();
  class ExposedNamespaces extends PostgreSQLCatalogNamespaces {
    withLock(mode, metadataLocation) {
      return this.changeNamespace(
        ['team'],
        async () => true,
        {
          ...(metadataLocation && { metadataLocation }),
          lockMode: mode,
        },
      );
    }
  }
  const catalog = new ExposedNamespaces(
    pool,
    'test',
    'file:///warehouse',
    false,
    false,
  );

  assert.equal(await catalog.withLock('shared'), true);
  assert.ok(calls.some(({ sql }) =>
    sql.includes('pg_advisory_xact_lock_shared')));

  const failure = new Error('commit reply lost');
  const query = client.query;
  client.query = async (sql, values) => {
    if (sql === 'COMMIT') {
      throw failure;
    }
    return query(sql, values);
  };
  const location = 'file:///warehouse/metadata.json';
  await assert.rejects(
    catalog.withLock('exclusive', location),
    (error) => {
      assert.equal(error.icebergCode, 'COMMIT_STATE_UNKNOWN');
      assert.equal(error.metadataLocation, location);
      assert.equal(error.cause, failure);
      return true;
    },
  );
  },
);

test('PostgreSQL namespace listing honors aborts and view schema support',
  async () => {
    const { catalog, calls, setFunctionRelation, setRecordType } = database();
    const controller = new AbortController();
    controller.abort();
    await assert.rejects(
      catalog.listNamespaceLocations({ signal: controller.signal }),
      { name: 'AbortError' },
    );
    assert.equal(calls.length, 0);
    assert.equal(catalog.objectFilter('function'), '');
    assert.match(catalog.objectFilter('table'), /coalesce/);
    assert.match(catalog.objectFilter('view'), /iceberg_type = 'VIEW'/);
    await assert.rejects(catalog.requireViewSupport(), {
      icebergCode: 'UNSUPPORTED_FEATURE',
    });
    setRecordType(true);
    await catalog.requireViewSupport();
    await catalog.requireViewSupport();
    assert.match(catalog.objectFilter('table'), /iceberg_type IS NULL/);

    assert.equal(await catalog.upgradeSchema(), false);
    setRecordType(false);
    assert.equal(await catalog.upgradeSchema(), true);
    assert.equal(await catalog.upgradeSchema(), false);
    setFunctionRelation(true);
    assert.equal(await catalog.hasFunctionRelation(catalog.pool), true);
    const queriesBeforeCachedLookup = calls.length;
    assert.equal(await catalog.hasFunctionRelation(catalog.pool), true);
    assert.equal(calls.length, queriesBeforeCachedLookup);
    assert.equal(await catalog.hasFunctionRelation({ query: async () => ({
      rows: [{ ready: false }],
    }) }), false);
  },
);
