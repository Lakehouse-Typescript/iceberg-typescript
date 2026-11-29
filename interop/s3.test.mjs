import assert from 'node:assert/strict';
import { connectBasinCatalog } from '../dist/entrypoints/basin.js';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { CreateBucketCommand, S3Client } from '@aws-sdk/client-s3';
import { IcebergTable, RestCatalog } from '../dist/index.js';
import { createS3FileIO } from '../dist/entrypoints/s3.js';
import { availablePort, startFixture } from './fixture-process.mjs';

const catalogJar = process.env.ICEBERG_REST_FIXTURE_JAR;
const storageJar = process.env.ICEBERG_S3MOCK_JAR;
const java = process.env.JAVA_HOME
  ? join(process.env.JAVA_HOME, 'bin/java')
  : 'java';
const credentials = {
  accessKeyId: 'fixture-access-key',
  secretAccessKey: 'fixture-secret-key',
  sessionToken: 'fixture-session',
};
const region = 'us-east-1';
const bucket = 'iceberg-fixture';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

test(
  'exchanges S3-backed v1, v2 and v3 tables with the Java REST catalog',
  { skip: !catalogJar || !storageJar },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-s3-reference-'));
    const processes = [];
    t.after(async () => {
      await Promise.all(processes.map((stop) => stop()));
      await rm(dir, { recursive: true, force: true });
    });
    const storagePort = await availablePort();
    const objectEndpoint = `http://127.0.0.1:${storagePort}`;
    await startFixture(
      processes,
      java,
      [
        '-jar',
        storageJar,
        '--server.address=127.0.0.1',
        `--server.port=${storagePort}`,
        '--server.ssl.enabled=false',
        `--com.adobe.testing.s3mock.store.root=${join(dir, 'objects')}`,
      ],
      objectEndpoint,
    );
    const bootstrap = new S3Client({
      region,
      credentials,
      forcePathStyle: true,
      endpoint: objectEndpoint,
    });
    try {
      await bootstrap.send(new CreateBucketCommand({ Bucket: bucket }));
    } finally {
      bootstrap.destroy();
    }

    const catalogPort = await availablePort();
    const catalogEndpoint = `http://127.0.0.1:${catalogPort}`;
    await startFixture(
      processes,
      java,
      ['-Dorg.slf4j.simpleLogger.defaultLogLevel=warn', '-jar', catalogJar],
      catalogEndpoint + '/v1/config',
      {
        ...process.env,
        AWS_REGION: region,
        CATALOG_REST_PORT: String(catalogPort),
        CATALOG_WAREHOUSE: `s3://${bucket}/warehouse`,
        CATALOG_URI: 'jdbc:sqlite:' + join(dir, 'catalog.db'),
        CATALOG_IO__IMPL: 'org.apache.iceberg.aws.s3.S3FileIO',
        CATALOG_CLIENT_REGION: region,
        CATALOG_S3_ENDPOINT: objectEndpoint,
        CATALOG_S3_PATH__STYLE__ACCESS: 'true',
        CATALOG_S3_ACCESS__KEY__ID: credentials.accessKeyId,
        CATALOG_S3_SECRET__ACCESS__KEY: credentials.secretAccessKey,
        CATALOG_S3_SESSION__TOKEN: credentials.sessionToken,
        CATALOG_INCLUDE__CREDENTIALS: 'true',
      },
    );
    const options = { endpoint: objectEndpoint, pathStyle: true, region };
    const io = createS3FileIO({ ...options, credentials });
    t.after(io.destroy);
    const immutable = `s3://${bucket}/immutable`;
    await io.write(immutable, Uint8Array.of(1, 2, 3, 4));
    assert.deepEqual(await io.readRange(immutable, 1n, 2), Uint8Array.of(2, 3));
    await assert.rejects(
      io.write(immutable, Uint8Array.of(0)),
      (error) => error.$metadata?.httpStatusCode === 412,
    );
    assert.deepEqual(await io.read(immutable), Uint8Array.of(1, 2, 3, 4));
    await io.delete(immutable);

    const multipart = createS3FileIO({
      ...options,
      credentials,
      multipart: { partSizeBytes: 5 * 1024 ** 2 },
    });
    t.after(multipart.destroy);
    const stagedLocation = `s3://${bucket}/multipart`;
    const staged = await multipart.createWriter(stagedLocation);
    const part = Buffer.alloc(5 * 1024 ** 2, 8);
    await staged.append(part);
    await staged.append(Uint8Array.of(13, 21));
    await assert.rejects(
      io.size(stagedLocation),
      (error) => error.$metadata?.httpStatusCode === 404,
    );
    await staged.finish();
    assert.equal(await io.size(stagedLocation), BigInt(part.length + 2));
    assert.deepEqual(
      await io.readRange(stagedLocation, BigInt(part.length - 1), 3),
      Uint8Array.of(8, 13, 21),
    );
    await io.delete(stagedLocation);

    const catalog = await RestCatalog.connect(catalogEndpoint, { s3: options });
    const namespace = ['s3_interop'];
    await catalog.createNamespace(namespace);
    for (const version of [1, 2, 3]) {
      const id = { namespace, name: 'events_v' + version };
      const created = await catalog.createTable(id, {
        schema,
        properties: { 'format-version': String(version) },
      });
      assert.match(created.metadataLocation, /^s3:\/\//);
      assert.equal(
        (await catalog.loadTableMetadata(id)).config['s3.session-token'],
        credentials.sessionToken,
      );
      await catalog.append(id, [{ id: 1n }], { format: 'avro' });
      const latest = await catalog.append(id, [{ id: 9_007_199_254_740_993n }]);
      const plan = await catalog.planTableScan(id);
      assert.equal(plan.tasks.length, 2);
      assert.ok(
        plan.tasks.every((task) =>
          task.file.path.startsWith(`s3://${bucket}/`),
        ),
      );
      assert.ok(
        plan.storageCredentials.some(
          (item) =>
            item.prefix === 's3' &&
            item.config['s3.session-token'] === credentials.sessionToken,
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

    const basin = await connectBasinCatalog({
      endpoint: catalogEndpoint,
      warehouse: `s3://${bucket}/warehouse`,
      token: 'fixture-token',
      s3Endpoint: objectEndpoint,
    });
    const id = { namespace, name: 'basin_v3' };
    await basin.createTable(id, {
      schema,
      properties: { 'format-version': '3' },
    });
    const committed = await basin.append(id, [{ id: 42n }]);
    const plan = await catalog.planTableScan(id);
    assert.equal(plan.tasks.length, 1);
    assert.match(plan.tasks[0].file.path, /\.parquet$/);
    assert.equal(
      (await catalog.loadTableMetadata(id)).metadataLocation,
      committed.metadataLocation,
    );
    assert.deepEqual(
      await Array.fromAsync(basin.scan(id, { planning: 'server' })),
      [{ id: 42n }],
    );
  },
);
