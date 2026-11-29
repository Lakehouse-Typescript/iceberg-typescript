// Azure scenarios Z1-Z5: ADLS Gen2 storage, an Azure-hosted REST catalog, and
// DuckDB and ClickHouse reading the same tables. See
// docs/platform-scenarios.md.
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, test } from 'node:test';
import { RestCatalog } from '../../dist/index.js';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';
import { createAzureFileIO } from '../../dist/entrypoints/azure.js';
import {
  assertVendedPrefix,
  clickhouse,
  clickhouseBin,
  column,
  delegation,
  duckdb,
  duckdbBin,
  exactLong,
  sqlString,
  uniqueName,
} from './engines.mjs';

const azure = sandbox();
const keyed = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'payload', type: 'string', required: false },
  ],
};

function sandbox() {
  const prefix = 'ICEBERG_AZURE_TEST_';
  const read = (key) => process.env[prefix + key];
  if (!read('ACCOUNT')) {
    return undefined;
  }
  for (const key of ['CONTAINER', 'SAS']) {
    if (!read(key)) {
      throw new Error(prefix + key + ' is required with ' + prefix + 'ACCOUNT');
    }
  }
  const host = read('ACCOUNT') + '.dfs.core.windows.net';
  const prefixPath = (read('PREFIX') ?? 'iceberg-typescript-it').replace(
    /^\/+|\/+$/g,
    '',
  );
  return {
    host,
    // An emulator such as Azurite serves the account at a custom endpoint.
    blobEndpoint: read('BLOB_ENDPOINT'),
    container: read('CONTAINER'),
    sas: read('SAS').replace(/^\?/, ''),
    root: `abfss://${read('CONTAINER')}@${host}/${prefixPath}`,
    connectionString: read('CONNECTION_STRING'),
    catalogUrl: read('CATALOG_URL'),
    catalogWarehouse: read('CATALOG_WAREHOUSE'),
    catalogToken: read('CATALOG_TOKEN'),
    catalogNamespace: read('CATALOG_NAMESPACE'),
  };
}

function endpoints() {
  return azure.blobEndpoint
    ? { endpoints: { [azure.host]: azure.blobEndpoint } }
    : {};
}

function fileIO(blockUpload) {
  return createAzureFileIO({
    credentials: { sasToken: azure.sas },
    ...endpoints(),
    ...(blockUpload && { blockUpload }),
  });
}

/** Opens a local SQLite catalog whose warehouse lives in ADLS Gen2. */
async function openCatalog(t, io = fileIO()) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-azure-'));
  const database = join(directory, 'catalog.db');
  const warehouse = azure.root + '/' + uniqueName('warehouse');
  const open = () => SQLiteCatalog.open(database, { warehouse, fileIO: io });
  const catalog = await open();
  catalog.createNamespace(['it']);
  const id = { namespace: ['it'], name: uniqueName() };
  const table = await catalog.createTable(id, keyed, { formatVersion: 2 });
  // One hook, so the catalog closes before its database file is removed.
  t.after(async () => {
    try {
      await catalog.dropTable(id, true);
      catalog.close();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
  return { catalog, id, open, table };
}

/** The table's path inside its container, as ClickHouse expects it. */
function blobPath(table) {
  const location = table.metadata.location;
  return location.slice(location.indexOf('.dfs.core.windows.net/') + 22);
}

describe('Azure ADLS Gen2 and Azure-hosted catalogs', { skip: !azure }, () => {
  test('Z1 a SQLite catalog commits to ADLS Gen2 and reopens', async (t) => {
    const { id, open, table } = await openCatalog(t);
    const committed = await table.append([
      { id: 1n, payload: 'first' },
      { id: exactLong, payload: 'second' },
    ]);
    assert.ok(committed.metadataLocation.startsWith(azure.root));
    const reopened = await open();
    try {
      const loaded = await reopened.loadTableMetadata(id);
      assert.equal(
        loaded.metadata['current-snapshot-id'],
        committed.metadata['current-snapshot-id'],
      );
      assert.deepEqual(await column(loaded.scan()), [1n, exactLong]);
    } finally {
      reopened.close();
    }
  });

  test('Z2 a block upload of many blocks reads back with filters',
    async (t) => {
    const io = fileIO({ blockSizeBytes: 1024 * 1024 });
    const { table } = await openCatalog(t, io);
    const count = 120_000;
    let probe;
    function* rows() {
      for (let index = 0; index < count; index++) {
        const payload = randomBytes(60).toString('hex');
        if (index === 99_999) {
          probe = payload;
        }
        yield { id: BigInt(index), payload };
      }
    }
    const committed = await table.append(rows());
    const summary = committed.metadata.snapshots.at(-1).summary;
    assert.ok(
      Number(summary['added-files-size']) > 4 * 1024 * 1024,
      'Expected the data file to span several blocks',
    );
    assert.equal(await committed.countRows(), BigInt(count));
    assert.deepEqual(
      await Array.fromAsync(
        committed.scan({ where: { op: 'eq', column: 'id', value: 99_999n } }),
      ),
      [{ id: 99_999n, payload: probe }],
    );
  });

  test('Z3 an Azure-hosted REST catalog vends ADLS credentials', {
    skip:
      !azure?.catalogUrl &&
      'Set ICEBERG_AZURE_TEST_CATALOG_URL and its catalog variables',
  }, async (t) => {
    const connect = () =>
      RestCatalog.connect(azure.catalogUrl, {
        ...(azure.catalogWarehouse && { warehouse: azure.catalogWarehouse }),
        ...(azure.catalogToken && { token: azure.catalogToken }),
        headers: delegation,
        azure: endpoints(),
        allowLocalFileIO: false,
      });
    const catalog = await connect();
    const id = {
      namespace: [azure.catalogNamespace ?? 'default'],
      name: uniqueName(),
    };
    await catalog.createTable(id, {
      schema: keyed,
      properties: { 'format-version': '2' },
    });
    t.after(() => catalog.dropTable(id, true));
    await catalog.append(id, [{ id: exactLong, payload: 'rest' }]);
    const reopened = await connect();
    const loaded = await reopened.loadTableMetadata(id);
    assert.ok(loaded.metadataLocation?.startsWith('abfss://'));
    assertVendedPrefix(loaded, 'adls.sas-token.');
    assert.deepEqual(await column(reopened.scan(id)), [exactLong]);
  });

  test('Z4 DuckDB reads a table this library wrote to ADLS Gen2', {
    skip:
      ((!duckdbBin || !azure?.connectionString) &&
        'Set ICEBERG_DUCKDB_BIN and ICEBERG_AZURE_TEST_CONNECTION_STRING') ||
      // DuckDB sends abfss:// reads to the host in the path, which Iceberg
      // metadata pins to *.dfs.core.windows.net.
      (azure?.blobEndpoint &&
        'DuckDB cannot read abfss:// paths from an emulator endpoint'),
  }, async (t) => {
    const { table } = await openCatalog(t);
    const committed = await table.append([
      { id: 1n, payload: 'a' },
      { id: exactLong, payload: 'b' },
    ]);
    const rows = await duckdb(
      'SELECT CAST(count(*) AS VARCHAR) AS n, ' +
        'CAST(max(id) AS VARCHAR) AS high FROM iceberg_scan(' +
        sqlString(committed.metadataLocation) +
        ')',
      [
        'INSTALL azure',
        'LOAD azure',
        'CREATE SECRET azure_it (TYPE azure, CONNECTION_STRING ' +
          sqlString(azure.connectionString) +
          ')',
      ],
      [azure.connectionString],
    );
    assert.deepEqual(rows, [{ n: '2', high: String(exactLong) }]);
  });

  test('Z5 ClickHouse reads a table this library wrote to ADLS Gen2', {
    skip:
      (!clickhouseBin || !azure?.connectionString) &&
      'Set ICEBERG_CLICKHOUSE_BIN and ICEBERG_AZURE_TEST_CONNECTION_STRING',
  }, async (t) => {
    const { table } = await openCatalog(t);
    const committed = await table.append(
      Array.from({ length: 500 }, (_, index) => ({
        id: BigInt(index),
        payload: 'row-' + index,
      })),
    );
    const rows = await clickhouse(
      'SELECT toString(count()) AS n, toString(max(id)) AS high FROM ' +
        'icebergAzure(' +
        [azure.connectionString, azure.container, blobPath(committed)]
          .map(sqlString)
          .join(', ') +
        ')',
      { secrets: [azure.connectionString] },
    );
    assert.deepEqual(rows, [{ n: '500', high: '499' }]);
  });
});
