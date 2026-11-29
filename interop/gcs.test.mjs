import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable, RestCatalog } from '../dist/index.js';
import { createGcsFileIO } from '../dist/entrypoints/gcs.js';
import { availablePort, startFixture } from './fixture-process.mjs';

const catalogJar = process.env.ICEBERG_REST_FIXTURE_JAR;
const emulator = process.env.ICEBERG_FAKE_GCS_SERVER;
const java = process.env.JAVA_HOME
  ? join(process.env.JAVA_HOME, 'bin/java')
  : 'java';
const token = 'fixture-gcs-token';
const bucket = 'iceberg-fixture';
const project = 'iceberg-fixture';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

test(
  'exchanges GCS-backed v1, v2 and v3 tables with the Java REST catalog',
  { skip: !catalogJar || !emulator },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-gcs-reference-'));
    const processes = [];
    t.after(async () => {
      await Promise.all(processes.map((stop) => stop()));
      await rm(dir, { recursive: true, force: true });
    });
    const storagePort = await availablePort();
    const objectEndpoint = `http://127.0.0.1:${storagePort}`;
    const buckets = objectEndpoint + '/storage/v1/b?project=' + project;
    await startFixture(
      processes,
      emulator,
      [
        '-scheme',
        'http',
        '-host',
        '127.0.0.1',
        '-port',
        String(storagePort),
        '-external-url',
        objectEndpoint,
        '-backend',
        'memory',
      ],
      buckets,
    );
    const createdBucket = await fetch(buckets, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ name: bucket }),
    });
    const bucketBody = await createdBucket.text();
    assert.ok(createdBucket.ok, bucketBody);

    const catalogPort = await availablePort();
    const catalogEndpoint = `http://127.0.0.1:${catalogPort}`;
    await startFixture(
      processes,
      java,
      ['-Dorg.slf4j.simpleLogger.defaultLogLevel=warn', '-jar', catalogJar],
      catalogEndpoint + '/v1/config',
      {
        ...process.env,
        CATALOG_REST_PORT: String(catalogPort),
        CATALOG_WAREHOUSE: `gs://${bucket}/warehouse`,
        CATALOG_URI: 'jdbc:sqlite:' + join(dir, 'catalog.db'),
        CATALOG_IO__IMPL: 'org.apache.iceberg.gcp.gcs.GCSFileIO',
        CATALOG_GCS_PROJECT__ID: project,
        CATALOG_GCS_SERVICE_HOST: objectEndpoint,
        CATALOG_GCS_OAUTH2_TOKEN: token,
        CATALOG_INCLUDE__CREDENTIALS: 'true',
      },
    );

    const io = createGcsFileIO({ endpoint: objectEndpoint, token });
    const immutable = `gs://${bucket}/immutable`;
    await io.write(immutable, Uint8Array.of(1, 2, 3, 4));
    assert.deepEqual(await io.readRange(immutable, 1n, 2), Buffer.from([2, 3]));
    await assert.rejects(
      io.write(immutable, Uint8Array.of(0)),
      (error) => error.status === 412,
    );
    assert.deepEqual(await io.read(immutable), Buffer.from([1, 2, 3, 4]));
    await io.delete(immutable);

    const resumable = createGcsFileIO({
      endpoint: objectEndpoint,
      token,
      resumable: { chunkSizeBytes: 256 * 1024 },
    });
    const stagedLocation = `gs://${bucket}/resumable`;
    const staged = await resumable.createWriter(stagedLocation);
    const chunk = Buffer.alloc(256 * 1024, 8);
    await staged.append(chunk);
    await staged.append(Uint8Array.of(13, 21));
    await assert.rejects(
      io.size(stagedLocation),
      (error) => error.status === 404,
    );
    await staged.finish();
    assert.equal(await io.size(stagedLocation), BigInt(chunk.length + 2));
    assert.deepEqual(
      await io.readRange(stagedLocation, BigInt(chunk.length - 1), 3),
      Buffer.of(8, 13, 21),
    );
    await staged.abort();
    await assert.rejects(
      io.size(stagedLocation),
      (error) => error.status === 404,
    );

    const catalog = await RestCatalog.connect(catalogEndpoint, {
      gcs: { endpoint: objectEndpoint },
    });
    const namespace = ['gcs_interop'];
    await catalog.createNamespace(namespace);
    for (const version of [1, 2, 3]) {
      const id = { namespace, name: 'events_v' + version };
      const created = await catalog.createTable(id, {
        schema,
        properties: { 'format-version': String(version) },
      });
      assert.match(created.metadataLocation, /^gs:\/\//);
      assert.equal(
        (await catalog.loadTableMetadata(id)).config['gcs.oauth2.token'],
        token,
      );
      await catalog.append(id, [{ id: 1n }], { format: 'avro' });
      const latest = await catalog.append(id, [{ id: 9_007_199_254_740_993n }]);
      const plan = await catalog.planTableScan(id);
      assert.equal(plan.tasks.length, 2);
      assert.ok(
        plan.tasks.every((task) =>
          task.file.path.startsWith(`gs://${bucket}/`),
        ),
      );
      assert.ok(
        plan.storageCredentials.some(
          (item) =>
            item.prefix === 'gcp' && item.config['gcs.oauth2.token'] === token,
        ),
      );
      const expected = [1n, 9_007_199_254_740_993n];
      for (const planning of ['client', 'server']) {
        const rows = await Array.fromAsync(
          catalog.scan(id, { columns: ['id'], planning }),
        );
        assert.deepEqual(rows.map((row) => row.id).sort(), expected);
      }
      const reopened = await IcebergTable.fromMetadata(
        latest.metadataLocation,
        io,
      );
      assert.deepEqual(
        (await Array.fromAsync(reopened.scan({ columns: ['id'] })))
          .map((row) => row.id)
          .sort(),
        expected,
      );
    }
  },
);
