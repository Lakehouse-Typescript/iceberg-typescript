import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, describe, test } from 'node:test';
import { catalogConsumer } from './catalog-guide-fixture.mjs';

const { RestCatalog, loadEntry, runGuide, close } =
  await catalogConsumer('cloud-catalogs.md');
const { connectGlueCatalog } = await loadEntry('iceberg-typescript/glue');
after(close);

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const exactLong = 9_007_199_254_740_993n;
const delegation = { 'X-Iceberg-Access-Delegation': 'vended-credentials' };

function sandbox(prefix, keys) {
  const warehouse = process.env[prefix + '_WAREHOUSE'];
  if (!warehouse) {
    return;
  }
  const entries = keys.map((key) => {
    const name = prefix + '_' + key;
    const value = process.env[name];
    if (!value) {
      throw new Error(
        name + ' is required when ' + prefix + '_WAREHOUSE is configured',
      );
    }
    return [key.toLowerCase(), value];
  });
  return { warehouse, ...Object.fromEntries(entries) };
}

const glue = sandbox('ICEBERG_GLUE_TEST', ['REGION', 'NAMESPACE', 'LOCATION']);
const s3Tables = sandbox('ICEBERG_S3TABLES_TEST', ['REGION', 'NAMESPACE']);
const bigLake = sandbox('ICEBERG_BIGLAKE_TEST', [
  'TOKEN',
  'PROJECT',
  'NAMESPACE',
]);
const databricks = sandbox('ICEBERG_DATABRICKS_TEST', [
  'URL',
  'TOKEN',
  'NAMESPACE',
  'DELTA_TABLE',
]);
const oneLake = sandbox('ICEBERG_ONELAKE_TEST', ['TOKEN', 'NAMESPACE']);

async function temporaryTable(t, catalog, namespace, scheme, baseLocation) {
  const id = {
    namespace: [namespace],
    name: 'iceberg_interop_' + randomUUID().replaceAll('-', ''),
  };
  const location =
    baseLocation && baseLocation.replace(/\/+$/, '') + '/' + id.name;
  if (location && !location.startsWith(scheme)) {
    throw new Error('Expected a sandbox object storage location');
  }
  const created = await catalog.createTable(id, {
    schema,
    location,
    properties: { 'format-version': '2' },
  });
  t.after(() => catalog.dropTable(id, true));
  assert.ok(
    created.metadataLocation?.startsWith(scheme),
    'Expected a table in sandbox object storage',
  );
  return id;
}

async function read(catalog, id, options = {}) {
  const rows = await Array.fromAsync(
    catalog.scan(id, { columns: ['id'], ...options }),
  );
  return rows.map((row) => row.id).sort();
}

function assertVendedCredentials(table, ...keys) {
  const configs = [
    table.config,
    ...table.storageCredentials.map((credential) => credential.config),
  ];
  assert.ok(
    configs.some((config) =>
      keys.every(
        (key) => typeof config[key] === 'string' && config[key].length > 0,
      ),
    ),
    'Expected temporary storage credentials from the catalog',
  );
}

async function assertCloudGuide(heading, id, env) {
  const stdout = await runGuide(heading, id, { env });
  assert.ok(stdout.includes('Table: ' + id.name), stdout);
  assert.ok(stdout.includes('Iceberg version: 2'), stdout);
  assert.ok(stdout.includes(String(exactLong) + 'n'), stdout);
}

function connectAws(settings) {
  return connectGlueCatalog({
    region: settings.region,
    warehouse: settings.warehouse,
    accessDelegation: 'vended-credentials',
    s3: {
      credentials: async () => {
        throw new Error('Expected S3 credentials vended by AWS Glue');
      },
    },
  });
}

describe('AWS Glue sandbox', { skip: !glue }, () => {
  function connect() {
    return connectAws(glue);
  }

  test(
    'signs a catalog append and scans with Lake Formation vended credentials',
    async (t) => {
      const catalog = await connect();
      const id = await temporaryTable(
        t,
        catalog,
        glue.namespace,
        's3://',
        glue.location,
      );
      const appended = await catalog.append(id, [{ id: exactLong }]);
      const reopened = await connect();
      const loaded = await reopened.loadTableMetadata(id);
      assert.equal(
        loaded.metadata['current-snapshot-id'],
        appended.metadata['current-snapshot-id'],
      );
      assertVendedCredentials(loaded, 's3.access-key-id', 's3.session-token');
      assert.deepEqual(await read(reopened, id), [exactLong]);
      await assertCloudGuide('AWS Glue', id, {
        ICEBERG_AWS_REGION: glue.region,
        ICEBERG_WAREHOUSE: glue.warehouse,
      });
    },
  );

  test('lists and opens a table using the negotiated Glue catalog prefix',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(
      t,
      catalog,
      glue.namespace,
      's3://',
      glue.location,
    );
    const tables = await catalog.listTables(id.namespace, { pageSize: 1 });
    assert.ok(tables.some((candidate) => candidate.name === id.name));
    assert.equal(await catalog.tableExists(id), true);
    assert.equal(
      (await catalog.loadTableMetadata(id)).metadata['format-version'], 2,
    );
  });
});

describe('Amazon S3 Tables through Glue', { skip: !s3Tables }, () => {
  test('appends and reopens an S3 Tables snapshot from the Glue guide', async (t) => {
    const catalog = await connectAws(s3Tables);
    const id = await temporaryTable(t, catalog, s3Tables.namespace, 's3://');
    await catalog.append(id, [{ id: exactLong }]);
    await assertCloudGuide('AWS Glue', id, {
      ICEBERG_AWS_REGION: s3Tables.region,
      ICEBERG_WAREHOUSE: s3Tables.warehouse,
    });
  });
});

describe('Google BigLake sandbox', { skip: !bigLake }, () => {
  function connect() {
    return RestCatalog.connect(
      'https://biglake.googleapis.com/iceberg/v1/restcatalog',
      {
        warehouse: bigLake.warehouse,
        token: bigLake.token,
        headers: { ...delegation, 'x-goog-user-project': bigLake.project },
        gcs: {},
      },
    );
  }

  test('loads a table and scans GCS with downscoped credentials', async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, bigLake.namespace, 'gs://');
    await catalog.append(id, [{ id: 1n }, { id: exactLong }]);
    assertVendedCredentials(
      await catalog.loadTableMetadata(id), 'gcs.oauth2.token',
    );
    assert.deepEqual(
      await read(catalog, id, {
        where: { op: 'eq', column: 'id', value: exactLong },
      }),
      [exactLong],
    );
    await assertCloudGuide('Google BigLake', id, {
      ICEBERG_WAREHOUSE: bigLake.warehouse,
      ICEBERG_BILLING_PROJECT: bigLake.project,
      ICEBERG_TOKEN: bigLake.token,
      ICEBERG_BIGLAKE_ACCESS: 'vended',
    });
  });

  test(
    'commits a second snapshot and opens both snapshots with delegated GCS access',
    async (t) => {
      const catalog = await connect();
      const id = await temporaryTable(t, catalog, bigLake.namespace, 'gs://');
      const first = await catalog.append(id, [{ id: 1n }]);
      const second = await catalog.append(id, [{ id: exactLong }]);
      assert.notEqual(
        first.metadata['current-snapshot-id'],
        second.metadata['current-snapshot-id'],
      );
      const reopened = await connect();
      assert.deepEqual(
        await read(reopened, id, {
          snapshotId: first.metadata['current-snapshot-id'],
        }),
        [1n],
      );
      assert.deepEqual(await read(reopened, id), [1n, exactLong]);
    },
  );
});

describe('Microsoft Fabric OneLake sandbox', { skip: !oneLake }, () => {
  function connect() {
    return RestCatalog.connect(
      'https://onelake.table.fabric.microsoft.com/iceberg',
      {
        warehouse: oneLake.warehouse,
        token: oneLake.token,
        accessDelegation: 'vended-credentials',
        azure: {},
      },
    );
  }

  test('appends and reopens a native Iceberg table using a scoped SAS', async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, oneLake.namespace, 'abfss://');
    const committed = await catalog.append(id, [{ id: exactLong }]);
    const reopened = await connect();
    const loaded = await reopened.loadTableMetadata(id);
    assert.equal(
      loaded.metadata['current-snapshot-id'],
      committed.metadata['current-snapshot-id'],
    );
    assert.ok(loaded.storageCredentials.some(({ prefix, config }) =>
      prefix.startsWith('https://') &&
      Object.keys(config).some((key) => key.startsWith('adls.sas-token.')),
    ));
    assert.deepEqual(await read(reopened, id), [exactLong]);
    await assertCloudGuide('Microsoft Fabric OneLake', id, {
      ICEBERG_WAREHOUSE: oneLake.warehouse,
      ICEBERG_TOKEN: oneLake.token,
    });
  });
});

describe('Databricks Unity Catalog sandbox', { skip: !databricks }, () => {
  function connect() {
    return RestCatalog.connect(
      new URL('/api/2.1/unity-catalog/iceberg-rest', databricks.url),
      {
        warehouse: databricks.warehouse,
        token: databricks.token,
        headers: delegation,
        s3: {},
      },
    );
  }

  test(
    'creates and appends to managed Iceberg using vended S3 credentials',
    async (t) => {
      const catalog = await connect();
      const id = await temporaryTable(
        t,
        catalog,
        databricks.namespace,
        's3://',
      );
      const committed = await catalog.append(id, [{ id: exactLong }]);
      const reopened = await connect();
      const loaded = await reopened.loadTableMetadata(id);
      assert.equal(
        loaded.metadata['current-snapshot-id'],
        committed.metadata['current-snapshot-id'],
      );
      assertVendedCredentials(loaded, 's3.access-key-id', 's3.session-token');
      assert.deepEqual(await read(reopened, id), [exactLong]);
    },
  );

  test('scans a seeded Delta table exposed through Iceberg REST', async () => {
    const catalog = await connect();
    const id = {
      namespace: [databricks.namespace],
      name: databricks.delta_table,
    };
    const ids = await read(catalog, id, { limit: 1 });
    assert.equal(ids.length, 1);
    assert.equal(typeof ids[0], 'bigint');
  });
});
