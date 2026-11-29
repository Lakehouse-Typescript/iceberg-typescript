import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { CommitConflictError } from '../dist/entrypoints/table.js';
import { SQLiteCatalog } from '../dist/entrypoints/sql.js';
import { viewSql } from '../dist/entrypoints/catalog-metadata.js';

const run = promisify(execFile);
const jar = process.env.ICEBERG_REST_FIXTURE_JAR;
const java = process.env.JAVA_HOME
  ? join(process.env.JAVA_HOME, 'bin/java')
  : 'java';
const fixture = fileURLToPath(
  new URL('./jdbc-fixture/JdbcViews.java', import.meta.url),
);
const namespace = ['shared', 'views'];
const typescript = { namespace, name: 'typescript_view' };
const javaView = { namespace, name: 'java_view' };
const renamed = { namespace, name: 'renamed_view' };
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const definition = (value) => ({
  schema,
  representations: ['spark', 'trino'].map((dialect) => ({
    type: 'sql',
    dialect,
    sql: 'SELECT ' + value + ' AS id',
  })),
});

test(
  'shares SQLite view creation, replacement, rollback and rename with Iceberg Java JdbcCatalog',
  { skip: !jar },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-view-interop-'));
    const db = join(dir, 'metastore.db');
    const warehouse = pathToFileURL(join(dir, 'warehouse'));
    const catalog = await SQLiteCatalog.open(db, { warehouse, name: 'shared' });
    t.after(async () => {
      catalog.close();
      await rm(dir, { recursive: true, force: true });
    });
    const reference = (action) =>
      run(
        java,
        [
          '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
          '-cp',
          jar,
          fixture,
          'jdbc:sqlite:' + db,
          warehouse.href,
          action,
          'shared',
        ],
        { timeout: 60_000 },
      );
    catalog.createNamespace(namespace);
    const created = await catalog.createView(typescript, definition(1));
    await reference('replace');
    const javaReplacement = await catalog.loadView(typescript, {
      expectedUuid: created.metadata['view-uuid'],
    });
    assert.equal(
      viewSql(javaReplacement.metadata, 'trino').sql,
      'SELECT 2 AS id',
    );
    await assert.rejects(
      catalog.replaceView(typescript, definition(3), {
        expectedMetadataLocation: created.metadataLocation,
      }),
      CommitConflictError,
    );
    const third = await catalog.replaceView(typescript, definition(3), {
      expectedMetadataLocation: javaReplacement.metadataLocation,
    });
    assert.equal(third.metadata['current-version-id'], 3);
    const rolled = await catalog.rollbackView(typescript, 1, {
      expectedMetadataLocation: third.metadataLocation,
    });
    assert.equal(viewSql(rolled.metadata, 'spark').sql, 'SELECT 1 AS id');
    assert.equal(
      viewSql((await catalog.loadView(javaView)).metadata, 'spark').sql,
      'SELECT 10 AS id',
    );
    await catalog.replaceView(javaView, definition(11));
    catalog.renameView(javaView, renamed);
    await reference('inspect');
  },
);
