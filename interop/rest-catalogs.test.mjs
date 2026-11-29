import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { catalogConsumer } from './catalog-guide-fixture.mjs';
import {
  catalogFixture,
  startGravitino,
  startLakekeeper,
  startNessie,
  startPolaris,
} from './catalog-fixtures.mjs';

const {
  RestCatalog, parseIcebergJson, stringifyIcebergJson, verifyGuide, close,
} = await catalogConsumer('rest-catalogs.md', [
  '@aws-sdk/client-s3', '@smithy/protocol-http',
]);
after(close);

const polaris = process.env.ICEBERG_POLARIS_BIN;
const lakekeeper = process.env.ICEBERG_LAKEKEEPER_BIN;
const nessie = process.env.ICEBERG_NESSIE_JAR;
const gravitino = process.env.ICEBERG_GRAVITINO_HOME;
const gravitinoAws = process.env.ICEBERG_GRAVITINO_AWS_BUNDLE;
const jdbcDriver = process.env.ICEBERG_GRAVITINO_JDBC_DRIVER;
const silo = process.env.ICEBERG_SILO_BIN;
const postgres = process.env.ICEBERG_LAKEKEEPER_TEST_URL;
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const exactLong = 9_007_199_254_740_993n;

async function table(catalog, namespace, storage = /^s3:\/\//) {
  const id = { namespace: [namespace], name: 'events' };
  await catalog.createNamespace(id.namespace);
  const created = await catalog.createTable(id, {
    schema,
    properties: { 'format-version': '2' },
  });
  assert.match(created.metadataLocation, storage);
  assert.equal(created.metadata['format-version'], 2);
  return id;
}

async function scan(catalog, id, expected, selection = {}) {
  const rows = await Array.fromAsync(
    catalog.scan(id, { columns: ['id'], planning: 'client', ...selection }),
  );
  assert.deepEqual(rows.map((row) => row.id).sort(), expected);
}

async function assertVendedS3(catalog, id) {
  const loaded = await catalog.loadTableMetadata(id);
  assert.ok(
    [
      loaded.config,
      ...loaded.storageCredentials.map((item) => item.config),
    ].some(
      (config) =>
        config['s3.access-key-id'] &&
        config['s3.secret-access-key'] &&
        config['s3.session-token'],
    ),
    'Load table should vend temporary S3 credentials',
  );
  assert.ok(loaded.metadata['current-snapshot-id']);
}

async function readWithVendedCredentials(catalog, namespace) {
  const id = await table(catalog, namespace);
  await catalog.append(id, [{ id: exactLong }], { format: 'parquet' });
  await assertVendedS3(catalog, id);
  await scan(catalog, id, [exactLong]);
  const listed = await catalog.listTables(id.namespace);
  assert.deepEqual(listed, [id]);
  return id;
}

describe('Apache Polaris', { skip: !polaris || !silo }, () => {
  const resources = catalogFixture();
  let fixture;
  before(async () => {
    fixture = await startPolaris(resources, polaris, silo);
  });
  after(resources.close);

  test('scans a table using vended S3 credentials', async () => {
    const { endpoint, warehouse, headers, token, s3 } = fixture;
    const catalog = await RestCatalog.connect(endpoint, {
      warehouse,
      token,
      headers,
      accessDelegation: 'vended-credentials',
      s3,
    });
    const id = await readWithVendedCredentials(catalog, 'vended_read');
    await verifyGuide('Apache Polaris', fixture, id, exactLong);
  });

  test('uses app-managed S3 credentials without requesting delegation', async () => {
    const { endpoint, warehouse, headers, token, s3, s3Credentials } = fixture;
    const catalog = await RestCatalog.connect(endpoint, {
      warehouse,
      headers,
      token,
      accessDelegation: false,
      s3: { ...s3, credentials: s3Credentials },
      async fetch(url, options) {
        assert.equal(options.headers.get('x-iceberg-access-delegation'), null);
        return fetch(url, options);
      },
    });
    const id = await table(catalog, 'app_managed');
    await catalog.append(id, [{ id: exactLong }]);
    const loaded = await catalog.loadTableMetadata(id);
    assert.equal(loaded.config['s3.session-token'], undefined);
    assert.deepEqual(loaded.storageCredentials, []);
    await scan(catalog, id, [exactLong]);
  });

  test('renews OAuth2 and paginates in the non-default realm', async () => {
    const { endpoint, warehouse, headers, oauth2, s3 } = fixture;
    let grants = 0;
    let pages = 0;
    let rejectNextRead = false;
    const catalog = await RestCatalog.connect(endpoint, {
      warehouse,
      oauth2,
      headers,
      accessDelegation: 'vended-credentials',
      s3,
      async fetch(url, options) {
        if (url.href === oauth2.tokenUrl) {
          grants++;
          assert.equal(
            options.headers.get('polaris-realm'),
            headers['Polaris-Realm'],
          );
        }
        if (url.searchParams.get('pageSize') === '1') {
          pages++;
        }
        if (rejectNextRead && options.method === 'GET') {
          rejectNextRead = false;
          return new Response(null, {
            status: 401,
            headers: { 'WWW-Authenticate': 'Bearer error="invalid_token"' },
          });
        }
        return fetch(url, options);
      },
    });
    const id = await table(catalog, 'oauth_append');
    const other = { namespace: id.namespace, name: 'other' };
    await catalog.createTable(other, { schema });
    rejectNextRead = true;
    await catalog.loadNamespace(id.namespace);
    assert.equal(grants, 2);
    const listed = await catalog.listTables(id.namespace, { pageSize: 1 });
    const names = listed.map(({ name }) => name).sort();
    assert.deepEqual(names, ['events', 'other']);
    assert.ok(pages >= 2, 'Expected Polaris to return a continuation token');
    const first = await catalog.append(id, [{ id: 1n }], { format: 'avro' });
    const second = await catalog.append(id, [{ id: exactLong }], {
      format: 'parquet',
    });
    const loaded = await catalog.loadTableMetadata(id);
    assert.equal(loaded.metadataLocation, second.metadataLocation);
    assert.notEqual(first.metadataLocation, second.metadataLocation);
    await scan(catalog, id, [1n], {
      snapshotId: first.metadata['current-snapshot-id'],
    });
    await scan(catalog, id, [1n, exactLong]);
  });
});

describe('Lakekeeper', { skip: !lakekeeper || !silo || !postgres }, () => {
  const resources = catalogFixture();
  let fixture;
  before(async () => {
    fixture = await startLakekeeper(resources, lakekeeper, silo, postgres);
  });
  after(resources.close);

  test('renews vended S3 credentials on an authenticated catalog', async () => {
    const { endpoint, warehouse, oauth2, s3, tokenGrants } = fixture;
    const beforeGrants = tokenGrants();
    let expired = false;
    let renewals = 0;
    const catalog = await RestCatalog.connect(endpoint, {
      warehouse,
      oauth2,
      accessDelegation: 'vended-credentials',
      s3,
      async fetch(url, options) {
        const response = await fetch(url, options);
        if (!expired || !response.ok || options.method !== 'GET') {
          return response;
        }
        if (url.pathname.endsWith('/credentials')) {
          renewals++;
        }
        if (!url.pathname.endsWith('/tables/events')) {
          return response;
        }
        const table = parseIcebergJson(await response.text());
        const configs = [table.config, ...(table['storage-credentials'] ?? [])
          .map(({ config }) => config)];
        for (const config of configs) {
          if (config?.['s3.session-token']) {
            config['s3.session-token-expires-at-ms'] = '1';
          }
        }
        return new Response(stringifyIcebergJson(table), {
          status: response.status,
        });
      },
    });
    const id = await readWithVendedCredentials(catalog, 'vended_read');
    assert.equal(tokenGrants(), beforeGrants + 1);
    expired = true;
    await scan(catalog, id, [exactLong]);
    assert.ok(renewals > 0, 'Expected the catalog credentials endpoint');
  });

  test('appends and reads a table using remote S3 signing', async () => {
    const { endpoint, warehouse, token, s3 } = fixture;
    const signedMethods = new Set();
    const catalog = await RestCatalog.connect(endpoint, {
      warehouse,
      token,
      s3,
      accessDelegation: 'remote-signing',
      fetch: (url, options) => {
        if (
          options.method === 'POST' &&
          new URL(url).pathname.endsWith('/sign')
        ) {
          signedMethods.add(JSON.parse(options.body).method);
        }
        return fetch(url, options);
      },
    });
    const id = await table(catalog, 'remote_signing');
    const loaded = await catalog.loadTableMetadata(id);
    assert.equal(loaded.config['s3.remote-signing-enabled'], 'true');
    await catalog.append(id, [{ id: exactLong }], { format: 'parquet' });
    await scan(catalog, id, [exactLong]);
    assert.ok(signedMethods.has('PUT'));
    assert.ok(signedMethods.has('GET'));
  });

  test('selects identically named warehouses in different projects', async () => {
    const { endpoint, warehouse, projectId, token, s3 } = fixture;
    const settings = { token, s3, accessDelegation: 'vended-credentials' };
    const primary = await RestCatalog.connect(endpoint, {
      ...settings,
      warehouse,
    });
    const secondary = await RestCatalog.connect(endpoint, {
      ...settings,
      warehouse,
      headers: { 'x-project-id': projectId },
    });
    const qualified = await RestCatalog.connect(endpoint, {
      ...settings,
      warehouse: projectId + '/' + warehouse,
    });
    const id = await table(primary, 'project_routes');
    await table(secondary, 'project_routes');
    await primary.append(id, [{ id: 1n }]);
    await qualified.append(id, [{ id: exactLong }]);
    await scan(primary, id, [1n]);
    await scan(secondary, id, [exactLong]);
    await scan(qualified, id, [exactLong]);
    await verifyGuide('Lakekeeper', {
      ...fixture, warehouse: projectId + '/' + warehouse,
    }, id, exactLong);
  });
});

describe('Project Nessie', { skip: !nessie || !silo }, () => {
  const resources = catalogFixture();
  let fixture;
  before(async () => {
    fixture = await startNessie(resources, nessie, silo);
  });
  after(resources.close);

  function connect(ref = '', options = {}) {
    return RestCatalog.connect(fixture.endpoint + ref, {
      s3: fixture.s3,
      accessDelegation: 'vended-credentials',
      ...options,
    });
  }

  test('publishes through a branch URL while main retains its rows', async (
    ) => {
    const main = await connect();
    const id = await table(main, 'branches');
    await main.append(id, [{ id: 1n }]);
    const ref = 'experiments/week-1';
    await fixture.createReference(ref, 'BRANCH');
    const branch = await connect('/' + encodeURIComponent(ref) + '|primary');
    await branch.append(id, [{ id: exactLong }]);
    await scan(branch, id, [1n, exactLong]);
    await scan(main, id, [1n]);
  });

  test('appends and scans with Nessie signing the S3 requests', async () => {
    const signed = new Set();
    const catalog = await connect('', {
      accessDelegation: 'remote-signing',
      fetch(url, options) {
        if (options.method === 'POST' && url.pathname.endsWith('/sign')) {
          signed.add(parseIcebergJson(options.body).method);
        }
        return fetch(url, options);
      },
    });
    const id = await table(catalog, 'signed_storage');
    await catalog.append(id, [{ id: exactLong }]);
    await scan(catalog, id, [exactLong]);
    assert.ok(signed.has('PUT'));
    assert.ok(signed.has('GET'));
    await verifyGuide('Project Nessie', fixture, id, exactLong);
  });

  test('reports when the pinned server creates v2 for a v3 request', async () => {
    const catalog = await connect();
    const id = { namespace: ['format_check'], name: 'events' };
    await catalog.createNamespace(id.namespace);
    await assert.rejects(
      catalog.createTable(id, {
        schema,
        properties: { 'format-version': '3' },
      }),
      { icebergCode: 'INVALID_RESPONSE', message: /returned format-version 2/ },
    );
    const opened = await catalog.loadTableMetadata(id);
    assert.equal(opened.metadata['format-version'], 2);
  });

  test('reopens a tag with vended credentials and a named warehouse', async (
    ) => {
    const main = await connect('/main|secondary');
    const id = await table(main, 'tags');
    await main.append(id, [{ id: exactLong }]);
    await fixture.createReference('release', 'TAG');
    await main.append(id, [{ id: 1n }]);
    const tagged = await connect('/release|secondary');
    assert.match(
      (await tagged.loadTableMetadata(id)).metadata.location,
      /^s3:\/\/[^/]+\/secondary\//,
    );
    await assertVendedS3(tagged, id);
    await scan(tagged, id, [exactLong]);
    await scan(main, id, [1n, exactLong]);
  });
});

describe('Apache Gravitino', { skip: !gravitino }, () => {
  const resources = catalogFixture();
  let fixture;
  before(async () => {
    fixture = await startGravitino(resources, gravitino, {
      silo, awsBundle: gravitinoAws, postgres, jdbcDriver,
    });
  });
  after(resources.close);

  test('reads and writes with S3 credentials vended by Gravitino', {
    skip: !silo || !gravitinoAws || !postgres || !jdbcDriver,
  }, async () => {
    const catalog = await RestCatalog.connect(fixture.endpoint, {
      warehouse: 'objectstore',
      accessDelegation: 'vended-credentials',
      s3: fixture.s3,
    });
    const id = await readWithVendedCredentials(catalog, 'vended_storage');
    await verifyGuide('Apache Gravitino', {
      ...fixture, warehouse: 'objectstore',
    }, id, exactLong);
  });

  test(
    'routes identical table names to different storage through one endpoint',
    async () => {
      const east = await RestCatalog.connect(fixture.endpoint, {
        warehouse: 'east',
        allowLocalFileIO: true,
      });
      const west = await RestCatalog.connect(fixture.endpoint, {
        warehouse: 'west',
        allowLocalFileIO: true,
      });
      const id = await table(east, 'routes', /^file:/);
      await table(west, 'routes', /^file:/);
      await east.append(id, [{ id: 1n }], { format: 'avro' });
      await west.append(id, [{ id: exactLong }], { format: 'parquet' });
      const eastLocation = (await east.loadTableMetadata(id)).metadata.location;
      const westLocation = (await west.loadTableMetadata(id)).metadata.location;
      assert.ok(eastLocation.startsWith(fixture.location('east') + '/'));
      assert.ok(westLocation.startsWith(fixture.location('west') + '/'));
      await scan(east, id, [1n]);
      await scan(west, id, [exactLong]);
    },
  );

  test(
    'commits through a proxy warehouse and reads the snapshot directly from its backend',
    async () => {
      const direct = await RestCatalog.connect(fixture.endpoint, {
        warehouse: 'east',
        allowLocalFileIO: true,
      });
      const proxy = await RestCatalog.connect(fixture.endpoint, {
        warehouse: 'proxy',
        allowLocalFileIO: true,
      });
      const id = await table(direct, 'forwarding', /^file:/);
      const original = await proxy.loadTableMetadata(id);
      assert.equal(
        original.metadata['table-uuid'],
        (await direct.loadTableMetadata(id)).metadata['table-uuid'],
      );
      const written = await proxy.append(id, [{ id: exactLong }]);
      assert.ok(written.metadata['current-snapshot-id']);
      assert.equal(
        (await direct.loadTableMetadata(id)).metadata['current-snapshot-id'],
        written.metadata['current-snapshot-id'],
      );
      await scan(direct, id, [exactLong]);
      await scan(proxy, id, [exactLong]);
    },
  );
});
