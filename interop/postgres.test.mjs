import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { Pool } from 'pg';
import { CommitConflictError } from '../dist/entrypoints/table.js';
import { PostgreSQLCatalog } from '../dist/entrypoints/sql.js';
import { viewSql } from '../dist/entrypoints/catalog-metadata.js';

const run = promisify(execFile);
const connectionString = process.env.ICEBERG_POSTGRES_TEST_URL;
const java = process.env.JAVA_HOME
  ? join(process.env.JAVA_HOME, 'bin/java')
  : 'java';
const root = fileURLToPath(new URL('.', import.meta.url));
const source = join(root, 'postgres-fixture', 'PostgresTables.java');
const viewSource = join(root, 'jdbc-fixture', 'JdbcViews.java');
const namespace = ['shared', 'events'];
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const rows = (table) =>
  Array.fromAsync(table.scan()).then((records) =>
    records.map((row) => row.id).sort(),
  );

test(
  'Iceberg Java and TypeScript exchange v1–v3 Parquet tables and views through PostgreSQL',
  { skip: !connectionString },
  async (t) => {
    const pool = new Pool({ connectionString });
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-postgres-interop-'));
    const warehouse = pathToFileURL(join(dir, 'warehouse'));
    const catalogName = 'test_' + randomBytes(8).toString('hex');
    t.after(async () => {
      try {
        await pool.query('DELETE FROM iceberg_tables WHERE catalog_name = $1', [
          catalogName,
        ]);
        await pool.query(
          'DELETE FROM iceberg_namespace_properties WHERE catalog_name = $1',
          [catalogName],
        );
      } finally {
        await pool.end();
        await rm(dir, { recursive: true, force: true });
      }
    });
    const catalog = await PostgreSQLCatalog.open(pool, {
      warehouse,
      name: catalogName,
    });
    const cp = join(dir, 'classpath.txt');
    await run(
      'mvn',
      ['-q', 'dependency:build-classpath', '-Dmdep.outputFile=' + cp],
      { cwd: root, timeout: 60_000 },
    );
    const classpath = (await readFile(cp, 'utf8')).trim();
    const url = new URL(connectionString);
    const env = {
      ...process.env,
      ICEBERG_TEST_JDBC_URI:
        'jdbc:postgresql://' + url.host + url.pathname + url.search,
      ICEBERG_TEST_JDBC_USER: url.username
        ? decodeURIComponent(url.username)
        : process.env.PGUSER,
      ICEBERG_TEST_JDBC_PASSWORD: url.password
        ? decodeURIComponent(url.password)
        : process.env.PGPASSWORD,
    };
    const reference = async (fixture, ...args) => {
      try {
        await run(java, ['-cp', classpath, fixture, ...args], {
          env,
          timeout: 60_000,
        });
      } catch (error) {
        throw new Error(error.stderr || error.message, { cause: error });
      }
    };
    const javaTables = (action) =>
      reference(source, warehouse.href, catalogName, action);
    const javaViews = (action) =>
      reference(
        viewSource,
        env.ICEBERG_TEST_JDBC_URI,
        warehouse.href,
        action,
        catalogName,
      );
    await catalog.createNamespace(namespace, { owner: 'TypeScript' });
    const versions = [1, 2, 3];
    const stale = [];
    for (const formatVersion of versions) {
      const id = { namespace, name: 'typescript_v' + formatVersion };
      const table = await catalog.createTable(id, schema, {
        formatVersion,
        properties: { 'write.metadata.compression-codec': 'gzip' },
      });
      stale.push(await table.append([{ id: 1n }]));
    }
    await javaTables('append');
    for (const [index, version] of versions.entries()) {
      assert.deepEqual(await rows(await stale[index].append([{ id: 3n }])), [
        1n,
        2n,
        3n,
      ]);
      const createdByJava = await catalog.loadTable({
        namespace,
        name: 'java_v' + version,
      });
      assert.equal(createdByJava.metadata['format-version'], version);
      assert.deepEqual(await rows(createdByJava), [4n]);
      assert.deepEqual(await rows(await createdByJava.append([{ id: 5n }])), [
        4n,
        5n,
      ]);
    }
    const batch = ['typescript_v1', 'java_v2', 'typescript_v3'].map((name) => ({
      namespace,
      name,
    }));
    await catalog.transaction(batch, async (tx) => {
      for (const id of batch) {
        await tx.table(id).append([{ id: 6n }]);
      }
    });
    await javaTables('inspect');
    assert.deepEqual(await rows(await catalog.loadTable(batch[0])), [
      1n,
      2n,
      3n,
      6n,
      7n,
    ]);
    assert.deepEqual(await rows(await catalog.loadTable(batch[1])), [
      4n,
      5n,
      6n,
      7n,
    ]);
    assert.deepEqual(await rows(await catalog.loadTable(batch[2])), [
      1n,
      2n,
      3n,
      6n,
      7n,
    ]);

    const viewNamespace = ['shared', 'views'];
    const typescriptView = {
      namespace: viewNamespace,
      name: 'typescript_view',
    };
    const javaView = { namespace: viewNamespace, name: 'java_view' };
    const renamed = { namespace: viewNamespace, name: 'renamed_view' };
    const viewSchema = {
      ...schema,
      fields: [{ ...schema.fields[0], type: 'int' }],
    };
    const definition = (number) => ({
      schema: viewSchema,
      representations: ['spark', 'trino'].map((dialect) => ({
        type: 'sql',
        dialect,
        sql: 'SELECT ' + number + ' AS id',
      })),
    });
    await catalog.createNamespace(viewNamespace);
    const initial = await catalog.createView(typescriptView, definition(1));
    await javaViews('replace');
    const replaced = await catalog.loadView(typescriptView, {
      expectedUuid: initial.metadata['view-uuid'],
    });
    assert.equal(viewSql(replaced.metadata, 'trino').sql, 'SELECT 2 AS id');
    await assert.rejects(
      catalog.replaceView(typescriptView, definition(3), {
        expectedMetadataLocation: initial.metadataLocation,
      }),
      CommitConflictError,
    );
    const third = await catalog.replaceView(typescriptView, definition(3), {
      expectedMetadataLocation: replaced.metadataLocation,
    });
    await catalog.rollbackView(typescriptView, 1, {
      expectedMetadataLocation: third.metadataLocation,
    });
    assert.equal(
      viewSql((await catalog.loadView(javaView)).metadata, 'spark').sql,
      'SELECT 10 AS id',
    );
    await catalog.replaceView(javaView, definition(11));
    await catalog.renameView(javaView, renamed);
    await javaViews('inspect');
  },
);
