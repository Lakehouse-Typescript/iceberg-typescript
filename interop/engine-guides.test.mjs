import assert from 'node:assert/strict';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { catalogFixture, startLakekeeper } from './catalog-fixtures.mjs';
import { catalogConsumer } from './catalog-guide-fixture.mjs';
import {
  clickhouse,
  clickhouseBin,
  duckdb,
  duckdbBin,
  exactLong,
  localPath,
  positions,
  sqlString,
  temporaryDirectory,
} from './platforms/engines.mjs';

const { code, runProgram, loadEntry, close, RestCatalog } =
  await catalogConsumer('sql-engines.md', ['@aws-sdk/client-s3']);
after(close);

const enginesMissing = !clickhouseBin || !duckdbBin;
const sharedFixtureMissing = enginesMissing ||
  !process.env.ICEBERG_LAKEKEEPER_BIN || !process.env.ICEBERG_SILO_BIN ||
  !process.env.ICEBERG_LAKEKEEPER_TEST_URL;
const expected = [
  { id: '2', region: 'us' },
  { id: String(exactLong), region: 'eu' },
];

function statements(heading, values = {}) {
  return code(heading, 'sql').trim().split(/;\s*(?:\n|$)/u)
    .filter(Boolean)
    .map((sql) => sql.replace(/'<([A-Z_]+)>'/gu, (_, name) => {
      assert.ok(Object.hasOwn(values, name), 'Missing example option ' + name);
      return sqlString(values[name]);
    }));
}

async function query(engine, heading, values = {}, setup = [], secrets = []) {
  const sql = statements(heading, values);
  const last = sql.pop();
  assert.ok(last, 'Expected a query under ' + heading);
  const commands = [...setup, ...sql];
  return engine === 'duckdb'
    ? duckdb(last, commands, secrets)
    : clickhouse(last, { setup: commands, secrets });
}

test('both SQL engines query a table from the npm package quickstart', {
  skip: enginesMissing,
}, async (t) => {
  const directory = join(await temporaryDirectory(t, 'iceberg-sql'), 'table');
  const metadata = (await runProgram(
    code('Create an Iceberg table with TypeScript'), [directory],
  )).trim();
  assert.ok(metadata.startsWith(join(directory, 'metadata') + '/'));
  const [clickhouseRows, duckdbRows] = await Promise.all([
    query('clickhouse', 'Read a TypeScript table in ClickHouse', {
      WAREHOUSE_PATH: directory,
    }),
    query('duckdb', 'Read a TypeScript table in DuckDB', {
      METADATA_PATH: metadata,
    }),
  ]);
  assert.deepEqual(clickhouseRows, expected);
  assert.deepEqual(duckdbRows, expected);
});

test('the npm package reads the table written by the ClickHouse quickstart', {
  skip: !clickhouseBin,
}, async (t) => {
  const root = await temporaryDirectory(t, 'iceberg-clickhouse');
  const directory = join(root, 'table');
  const title = 'Write an Iceberg table with ClickHouse';
  assert.deepEqual(await query('clickhouse', title, {
    WAREHOUSE_PATH: directory,
  }), expected);
  const loaded = await runProgram(
    code('Read a ClickHouse table from TypeScript'), [directory],
  );
  assert.deepEqual(JSON.parse(loaded), expected);
});

test('both SQL engines append and read v2 data through Lakekeeper', {
  skip: sharedFixtureMissing,
}, async (t) => {
  const resources = catalogFixture();
  t.after(resources.close);
  const fixture = await startLakekeeper(
    resources,
    process.env.ICEBERG_LAKEKEEPER_BIN,
    process.env.ICEBERG_SILO_BIN,
    process.env.ICEBERG_LAKEKEEPER_TEST_URL,
  );
  const config = {
    warehouse: fixture.warehouse,
    token: fixture.token,
    s3: fixture.s3,
    accessDelegation: 'vended-credentials',
  };
  const catalog = await RestCatalog.connect(fixture.endpoint, config);
  await catalog.createNamespace(['analytics']);
  const env = {
    ICEBERG_CATALOG_URL: fixture.endpoint,
    ICEBERG_WAREHOUSE: fixture.warehouse,
    ICEBERG_TOKEN: fixture.token,
    ICEBERG_NAMESPACE: 'analytics',
    ICEBERG_S3_ENDPOINT: fixture.s3.endpoint,
    ICEBERG_S3_REGION: fixture.s3.region,
  };
  const program = code('Seed and read a shared Iceberg table from TypeScript');
  const initialRows = await runProgram(program, ['seed'], env);
  assert.deepEqual(JSON.parse(initialRows), [String(exactLong)]);
  const secrets = [fixture.token];
  const setup = statements('Attach the Lakekeeper warehouse in DuckDB', {
    WAREHOUSE: fixture.warehouse,
    CATALOG_URL: fixture.endpoint,
    CATALOG_TOKEN: fixture.token,
  });
  const attachClickHouse = 'Attach the Lakekeeper warehouse in ClickHouse';
  const clickhouseSetup = statements(attachClickHouse, {
    WAREHOUSE: fixture.warehouse,
    CATALOG_URL: fixture.endpoint,
    AUTH_HEADER: 'Authorization: Bearer ' + fixture.token,
  });
  const read = 'Read the shared table in DuckDB';
  const readClickHouse = 'Read the shared table in ClickHouse';
  const original = [{ id: String(exactLong) }];
  assert.deepEqual(await query('duckdb', read, {}, setup, secrets), original);
  assert.deepEqual(
    await query('clickhouse', readClickHouse, {}, clickhouseSetup, secrets),
    original,
  );

  const append = statements('Append from DuckDB');
  const afterDuckDb = [{ id: '2' }, { id: String(exactLong) }];
  assert.deepEqual(
    await query('duckdb', read, {}, [...setup, ...append], secrets),
    afterDuckDb,
  );
  assert.deepEqual(
    await query('clickhouse', readClickHouse, {}, clickhouseSetup, secrets),
    afterDuckDb,
  );
  assert.deepEqual(
    JSON.parse(await runProgram(program, [], env)),
    ['2', String(exactLong)],
  );

  const appendClickHouse = statements('Append from ClickHouse');
  const ids = ['2', '7', String(exactLong)];
  const afterClickHouse = ids.map((id) => ({ id }));
  assert.deepEqual(await query(
    'clickhouse', readClickHouse, {}, [...clickhouseSetup, ...appendClickHouse],
    secrets,
  ), afterClickHouse);
  const reopened = await runProgram(program, [], env);
  assert.deepEqual(JSON.parse(reopened), ids);

  const id = { namespace: ['analytics'], name: 'engine_events' };
  const before = await catalog.loadTableMetadata(id);
  const projection = { columns: ['_file', '_pos'] };
  const previousPositions = await positions(catalog.scan(id, projection));
  assert.equal(previousPositions.length, ids.length);

  const rewritten = await runProgram(program, ['rewrite-manifests'], env);
  assert.deepEqual(JSON.parse(rewritten), ids);
  const after = await catalog.loadTableMetadata(id);
  assert.notEqual(
    after.metadata['current-snapshot-id'],
    before.metadata['current-snapshot-id'],
  );
  assert.deepEqual(
    new Set(await positions(catalog.scan(id, projection))),
    new Set(previousPositions),
  );
  assert.deepEqual(
    await query('duckdb', read, {}, setup, secrets),
    afterClickHouse,
  );
  assert.deepEqual(
    await query('clickhouse', readClickHouse, {}, clickhouseSetup, secrets),
    afterClickHouse,
  );
});

test('DuckDB applies TypeScript v3 Puffin deletion vectors', {
  skip: !duckdbBin,
}, async (t) => {
  const { LocalTable } = await loadEntry('iceberg-typescript/table');
  const root = await temporaryDirectory(t, 'iceberg-v3-vector');
  const directory = join(root, 'table');
  const table = await LocalTable.create(directory, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'region', type: 'string', required: true },
    ],
  }, { formatVersion: 3 });
  const original = await table.append([
    { id: 2n, region: 'us' },
    { id: 3n, region: 'us' },
    { id: exactLong, region: 'eu' },
  ]);
  const deleted = await original.deletePositions(await positions(original.scan({
    columns: ['_file', '_pos'],
    where: { op: 'eq', column: 'id', value: 3n },
  })));
  const tasks = await deleted.planFiles();
  assert.deepEqual(tasks.flatMap(({ deletes }) =>
    deletes.map(({ file }) => file.format)), ['PUFFIN']);
  assert.deepEqual(await query('duckdb', 'Read a TypeScript table in DuckDB', {
    METADATA_PATH: localPath(deleted.metadataLocation),
  }), expected);
});
