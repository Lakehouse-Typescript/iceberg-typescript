import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { availablePort, startFixture } from './fixture-process.mjs';

const run = promisify(execFile);
const long = 9_007_199_254_740_993n;
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: true },
    { id: 3, name: 'message', type: 'string', required: false },
  ],
};
const partitionSpec = {
  'spec-id': 0,
  fields: [{
    'source-id': 2, 'field-id': 1000, name: 'region', transform: 'identity',
  }],
};

async function installConsumer(dir) {
  const manifest = join(dir, 'package.json');
  await writeFile(manifest, '{"private":true,"type":"module"}\n');
  await run(process.execPath, [
    process.env.npm_execpath, 'install', '--ignore-scripts', '--no-audit',
    '--no-fund', '--no-package-lock', '--prefer-offline',
    process.env.ICEBERG_SPARK_ARCHIVE,
  ], { cwd: dir });
  const resolve = createRequire(manifest).resolve;
  const [catalog, manifests] = await Promise.all([
    import(pathToFileURL(resolve('iceberg-typescript/rest'))),
    import(pathToFileURL(resolve('iceberg-typescript/manifests'))),
  ]);
  return { ...catalog, ...manifests };
}

function runSpark(dir, endpoint, sql) {
  return run(process.env.ICEBERG_SPARK_SQL, [
    '--master', 'local[2]',
    '--jars', process.env.ICEBERG_SPARK_RUNTIME_JAR,
    '--conf', 'spark.ui.enabled=false',
    '--conf', 'spark.sql.shuffle.partitions=2',
    '--conf', 'spark.sql.session.timeZone=UTC',
    '--conf', 'spark.local.dir=' + dir,
    '--conf', 'spark.driver.bindAddress=127.0.0.1',
    '--conf',
    'spark.sql.extensions=org.apache.iceberg.spark.extensions.' +
      'IcebergSparkSessionExtensions',
    '--conf', 'spark.sql.catalog.demo=org.apache.iceberg.spark.SparkCatalog',
    '--conf', 'spark.sql.catalog.demo.type=rest',
    '--conf', 'spark.sql.catalog.demo.uri=' + endpoint,
    '-S', '-e', sql,
  ], {
    cwd: dir,
    env: { ...process.env, SPARK_LOCAL_IP: '127.0.0.1' },
    timeout: 180_000,
    maxBuffer: 4 * 1024 * 1024,
  });
}

async function readIds(table, snapshotId) {
  const rows = await Array.fromAsync(table.scan({ snapshotId }));
  return rows.map(({ id }) => id).sort((a, b) => (a < b ? -1 : Number(a > b)));
}

async function verifyV2Evolution(catalog, id, dir, endpoint, content, retry) {
  await catalog.updatePartitionSpec(id, [
    ...partitionSpec.fields,
    { 'source-id': 1, name: 'id_bucket', transform: 'bucket[4]' },
  ]);
  const append = (ids) => catalog.append(
    id, ids.map((id) => ({ id, region: 'north' })),
    { format: 'parquet', retries: 1 },
  );
  await append([5n, 6n]);
  const beforeDelete = await catalog.openTable(id);
  const beforeId = beforeDelete.metadata['current-snapshot-id'];
  await catalog.deleteEqual(id, ['id'], [{ id: 6n, region: 'north' }], {
    partitionSpec: 'current',
  });
  const afterDelete = await catalog.openTable(id);
  const deleteId = afterDelete.metadata['current-snapshot-id'];
  assert.deepEqual(await readIds(afterDelete), [2n, 4n, 5n, long]);
  await retry(() => append([6n]));

  const current = await catalog.openTable(id);
  const tasks = await current.planFiles();
  assert.equal(new Set(tasks.map(({ specId }) => specId)).size, 2);
  const applied = new Set(
    tasks.flatMap(({ deletes }) => deletes.map(({ file }) => file.content)),
  );
  assert.ok(applied.has(content.PositionDeletes));
  assert.ok(applied.has(content.EqualityDeletes));
  assert.deepEqual(await readIds(current, beforeId), [2n, 4n, 5n, 6n, long]);
  assert.deepEqual(await readIds(current), [2n, 4n, 5n, 6n, long]);

  const table = 'demo.ci.' + id.name;
  const { stdout } = await runSpark(dir, endpoint, `
    SELECT concat('BEFORE:', cast(id AS STRING))
      FROM ${table} VERSION AS OF ${beforeId} ORDER BY id;
    SELECT concat('DELETED:', cast(id AS STRING))
      FROM ${table} VERSION AS OF ${deleteId} ORDER BY id;
    SELECT concat('CURRENT:', cast(id AS STRING)) FROM ${table} ORDER BY id;
  `);
  const rows = stdout.split(/\r?\n/u)
    .filter((line) => /^(BEFORE|DELETED|CURRENT):/u.test(line));
  assert.deepEqual(rows, [
    ...[2n, 4n, 5n, 6n, long].map((id) => 'BEFORE:' + id),
    ...[2n, 4n, 5n, long].map((id) => 'DELETED:' + id),
    ...[2n, 4n, 5n, 6n, long].map((id) => 'CURRENT:' + id),
  ]);
}

function commitConflict() {
  let attempts;
  return {
    fetch(url, request) {
      if (attempts !== undefined && request.method === 'POST' &&
          url.pathname.endsWith('/tables/events_v2')) {
        if (++attempts === 1) {
          return Response.json({
            error: { type: 'CommitFailedException', message: 'Known conflict' },
          }, { status: 409 });
        }
      }
      return fetch(url, request);
    },
    async retry(append) {
      attempts = 0;
      try {
        await append();
        assert.equal(attempts, 2);
      } finally {
        attempts = undefined;
      }
    },
  };
}

test('Spark SQL and the npm archive exchange v2 and v3 table updates', {
  timeout: 240_000,
}, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-spark-'));
  const processes = [];
  t.after(async () => {
    try {
      await Promise.all(processes.map((stop) => stop()));
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
  const port = await availablePort();
  const endpoint = 'http://127.0.0.1:' + port;
  const java = process.env.JAVA_HOME
    ? join(process.env.JAVA_HOME, 'bin', 'java')
    : 'java';
  const [, { FileContent, RestCatalog }] = await Promise.all([
    startFixture(
      processes, java, ['-jar', process.env.ICEBERG_REST_FIXTURE_JAR],
      endpoint + '/v1/config', {
        ...process.env,
        CATALOG_REST_PORT: String(port),
        CATALOG_WAREHOUSE: pathToFileURL(join(dir, 'warehouse')).href,
        CATALOG_URI: 'jdbc:sqlite:' + join(dir, 'catalog.db'),
      }),
    installConsumer(dir),
  ]);
  const { fetch, retry } = commitConflict();
  const catalog = await RestCatalog.connect(endpoint, {
    fetch, allowLocalFileIO: true,
  });
  const namespace = ['ci'];
  await catalog.createNamespace(namespace);
  const tables = [2, 3].map((version) =>
    ({ version, id: { namespace, name: 'events_v' + version } }));
  const sql = [];
  for (const { version, id } of tables) {
    await catalog.createTable(id, {
      schema,
      partitionSpec,
      properties: {
        'format-version': String(version),
        'write.delete.mode': 'merge-on-read',
      },
    });
    await catalog.append(id, [
      { id: long, region: 'north', message: null },
      { id: 2n, region: 'south', message: 'outside the filter' },
    ], { format: 'parquet' });
    const table = 'demo.ci.' + id.name;
    sql.push(`
      SELECT concat('ICEBERG:${version}:', cast(id AS STRING), ':',
                    coalesce(message, 'NULL'))
        FROM ${table} WHERE region = 'north';
      INSERT INTO ${table} VALUES
        (3L, 'north', 'remove'), (4L, 'north', 'keep');
      DELETE FROM ${table} WHERE region = 'north' AND id = 3;
    `);
  }

  const { stdout } = await runSpark(dir, endpoint, sql.join('\n'));
  const rows = stdout.split(/\r?\n/u)
    .filter((line) => line.startsWith('ICEBERG:'));
  assert.deepEqual(
    rows, tables.map(({ version }) => `ICEBERG:${version}:${long}:NULL`),
  );

  for (const { version, id } of tables) {
    const table = await catalog.openTable(id);
    const tasks = await table.planFiles();
    const format = version === 2 ? 'PARQUET' : 'PUFFIN';
    const hasDelete = tasks.some(({ deletes }) =>
      deletes.some(({ file }) =>
        file.content === FileContent.PositionDeletes && file.format === format,
      ),
    );
    assert.ok(
      hasDelete, `Spark must write a v${version} ${format} delete file`,
    );
    const snapshots = table.metadata.snapshots;
    assert.equal(snapshots.length, 3);
    assert.deepEqual(await readIds(table), [2n, 4n, long]);
    assert.deepEqual(
      await readIds(table, snapshots.at(-2)['snapshot-id']),
      [2n, 3n, 4n, long],
    );
    if (version === 2) {
      await verifyV2Evolution(catalog, id, dir, endpoint, FileContent, retry);
    }
  }
});
