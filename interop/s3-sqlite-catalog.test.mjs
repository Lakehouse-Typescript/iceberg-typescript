import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { CreateBucketCommand, S3Client } from '@aws-sdk/client-s3';
import { createS3FileIO } from '../dist/entrypoints/s3.js';
import { SQLiteCatalog } from '../dist/entrypoints/sql.js';
import { availablePort, startFixture } from './fixture-process.mjs';

test('creates and reads an S3 table through a SQLite catalog', {
  skip: !process.env.ICEBERG_S3MOCK_JAR,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-s3-catalog-'));
  const cleanup = [];
  let catalog, io, client;
  try {
    const port = await availablePort();
    const endpoint = 'http://127.0.0.1:' + port;
    const credentials = {
      accessKeyId: 'fixture-access-key',
      secretAccessKey: 'fixture-secret-key',
    };
    await startFixture(cleanup, 'java', [
      '-jar', process.env.ICEBERG_S3MOCK_JAR,
      '--server.address=127.0.0.1', '--server.port=' + port,
      '--server.ssl.enabled=false',
      '--com.adobe.testing.s3mock.store.root=' + join(directory, 'objects'),
    ], endpoint);
    client = new S3Client({
      endpoint, region: 'us-east-1', forcePathStyle: true, credentials,
    });
    await client.send(new CreateBucketCommand({ Bucket: 'iceberg-fixture' }));
    io = createS3FileIO({
      endpoint, region: 'us-east-1', pathStyle: true, credentials,
    });
    catalog = await SQLiteCatalog.open(join(directory, 'catalog.db'), {
      warehouse: 's3://iceberg-fixture/warehouse', fileIO: io,
    });
    const id = { namespace: ['events'], name: 'records' };
    await catalog.createNamespace(id.namespace);
    const table = await catalog.createTable(id, {
      type: 'struct', 'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    });
    await table.append([{ id: 1n }]);
    const reopened = await catalog.loadTable(id);
    assert.deepEqual(
      (await Array.fromAsync(reopened.scan())).map((row) => row.id),
      [1n],
    );
  } finally {
    await catalog?.close();
    io?.destroy();
    client?.destroy();
    await Promise.all(cleanup.map((stop) => stop()));
    await rm(directory, { recursive: true, force: true });
  }
});
