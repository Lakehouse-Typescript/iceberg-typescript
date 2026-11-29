import assert from 'node:assert/strict';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { RestCatalog } from '../dist/index.js';
import { SQLiteCatalog } from '../dist/entrypoints/sql.js';
import { availablePort, startFixture } from './fixture-process.mjs';

const jar = process.env.ICEBERG_REST_FIXTURE_JAR;
const java = process.env.JAVA_HOME
  ? join(process.env.JAVA_HOME, 'bin/java')
  : 'java';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

test(
  'TypeScript and Java JdbcCatalog agree on SQLite metadata retention after each other’s commits',
  { skip: !jar },
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-sqlite-retention-interop-'),
    );
    const db = join(dir, 'catalog.db');
    const warehouse = pathToFileURL(join(dir, 'warehouse'));
    const processes = [];
    const native = await SQLiteCatalog.open(db, {
      warehouse,
      name: 'retention',
    });
    t.after(async () => {
      native.close();
      await Promise.all(processes.map((stop) => stop()));
      await rm(dir, { recursive: true, force: true });
    });
    const port = await availablePort();
    const endpoint = 'http://127.0.0.1:' + port;
    await startFixture(
      processes,
      java,
      ['-Dorg.slf4j.simpleLogger.defaultLogLevel=warn', '-jar', jar],
      endpoint + '/v1/config',
      {
        ...process.env,
        CATALOG_REST_PORT: String(port),
        CATALOG_URI: 'jdbc:sqlite:' + db,
        CATALOG_CATALOG_NAME: 'retention',
        CATALOG_WAREHOUSE: warehouse.href,
      },
    );
    const reference = await RestCatalog.connect(endpoint, {
      allowLocalFileIO: true,
    });
    const id = { namespace: ['shared'], name: 'events' };
    native.createNamespace(id.namespace);
    const created = await native.createTable(id, schema, {
      formatVersion: 3,
      properties: {
        'write.metadata.previous-versions-max': '1',
        'write.metadata.delete-after-commit.enabled': 'true',
        'write.metadata.compression-codec': 'gzip',
      },
    });
    await reference.commitTable({
      identifier: id,
      requirements: [],
      updates: [{ action: 'set-properties', updates: { marker: 'java' } }],
    });
    const javaHead = await native.loadTable(id);
    assert.equal(javaHead.metadata.properties.marker, 'java');
    assert.ok(
      (await native.loadTable(id)).metadata['metadata-log'].some(
        (entry) => entry['metadata-file'] === created.metadataLocation,
      ),
    );

    const tsHead = await javaHead.append([{ id: 1n }], { format: 'avro' });
    await assert.rejects(stat(new URL(created.metadataLocation)), {
      code: 'ENOENT',
    });
    const loadedByJava = await reference.loadTable(id);
    assert.equal(loadedByJava.metadataLocation, tsHead.metadataLocation);
    assert.equal(
      loadedByJava.metadata['metadata-log'][0]['metadata-file'],
      javaHead.metadataLocation,
    );
    assert.deepEqual(await Array.fromAsync(reference.scan(id)), [{ id: 1n }]);

    await reference.commitTable({
      identifier: id,
      requirements: [],
      updates: [
        { action: 'set-properties', updates: { marker: 'java-again' } },
      ],
    });
    await assert.rejects(stat(new URL(javaHead.metadataLocation)), {
      code: 'ENOENT',
    });
    const final = await native.loadTable(id);
    assert.deepEqual(
      final.metadata['metadata-log'].map((entry) => entry['metadata-file']),
      [tsHead.metadataLocation],
    );
    assert.deepEqual(await Array.fromAsync(final.scan()), [{ id: 1n }]);
  },
);
