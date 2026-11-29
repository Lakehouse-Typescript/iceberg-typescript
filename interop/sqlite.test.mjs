import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { SQLiteCatalog } from '../dist/entrypoints/sql.js';

const run = promisify(execFile);
const jar = process.env.ICEBERG_REST_FIXTURE_JAR;
const java = process.env.JAVA_HOME
  ? join(process.env.JAVA_HOME, 'bin/java')
  : 'java';
const fixture = fileURLToPath(
  new URL('./sqlite-fixture/JdbcTables.java', import.meta.url),
);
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
  'Iceberg Java and TypeScript exchange v1, v2, and v3 tables and Avro appends through one SQLite catalog',
  { skip: !jar },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-interop-'));
    const db = join(dir, 'metastore.db');
    const warehouse = pathToFileURL(join(dir, 'warehouse'));
    const catalog = await SQLiteCatalog.open(db, { warehouse, name: 'shared' });
    t.after(async () => {
      catalog.close();
      await rm(dir, { recursive: true, force: true });
    });
    const javaTables = (action) =>
      run(
        java,
        [
          '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
          '-cp',
          jar,
          fixture,
          db,
          warehouse.href,
          action,
        ],
        { timeout: 60_000 },
      );
    catalog.createNamespace(namespace, { owner: 'TypeScript' });
    const versions = [1, 2, 3];
    const stale = [];
    for (const formatVersion of versions) {
      const id = { namespace, name: 'typescript_v' + formatVersion };
      const table = await catalog.createTable(id, schema, {
        formatVersion,
        properties: { 'write.metadata.compression-codec': 'gzip' },
      });
      stale.push(await table.append([{ id: 1n }], { format: 'avro' }));
    }
    await javaTables('append');
    for (const [index, formatVersion] of versions.entries()) {
      const typescript = await stale[index].append([{ id: 3n }], {
        format: 'avro',
      });
      assert.deepEqual(await rows(typescript), [1n, 2n, 3n]);
      const createdByJava = await catalog.loadTable({
        namespace,
        name: 'java_v' + formatVersion,
      });
      assert.equal(createdByJava.metadata['format-version'], formatVersion);
      assert.deepEqual(await rows(createdByJava), [4n]);
      assert.deepEqual(
        await rows(
          await createdByJava.append([{ id: 5n }], { format: 'avro' }),
        ),
        [4n, 5n],
      );
    }
    await javaTables('inspect');
  },
);

test(
  'Iceberg Java reads v1, v2, and v3 tables after one TypeScript SQLite transaction',
  { skip: !jar },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-batch-interop-'));
    const db = join(dir, 'metastore.db');
    const warehouse = pathToFileURL(join(dir, 'warehouse'));
    const catalog = await SQLiteCatalog.open(db, { warehouse, name: 'shared' });
    t.after(async () => {
      catalog.close();
      await rm(dir, { recursive: true, force: true });
    });
    catalog.createNamespace(namespace, { owner: 'TypeScript' });
    const versions = [1, 2, 3];
    const ids = versions.map((version) => ({
      namespace,
      name: 'typescript_v' + version,
    }));
    await Promise.all(
      ids.map((id, index) =>
        catalog.createTable(id, schema, { formatVersion: versions[index] }),
      ),
    );
    const results = await catalog.transaction(ids, async (tx) => {
      for (const id of ids) {
        await tx.table(id).append([{ id: 6n }], { format: 'avro' });
      }
    });
    assert.deepEqual(
      results.map((table) => table.metadataVersion),
      [1, 1, 1],
    );
    await run(
      java,
      [
        '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
        '-cp',
        jar,
        fixture,
        db,
        warehouse.href,
        'inspect_batch',
      ],
      { timeout: 60_000 },
    );
  },
);
