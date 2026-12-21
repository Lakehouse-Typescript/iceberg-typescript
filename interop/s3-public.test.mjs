import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createS3FileIO } from '../dist/entrypoints/s3.js';

test('reads a public object from Amazon S3', async (t) => {
  // Public objects can use the storage request path without a signature.
  const io = createS3FileIO({
    region: 'us-east-1',
    timeoutMs: 15_000,
    signStorageRequest: async ({ uri, headers }) => ({ uri, headers }),
  });
  t.after(io.destroy);

  const location = 's3://noaa-oar-mlwp-data/README.txt';
  const bytes = await io.readBounded(location, 1024 * 1024);
  assert.ok(bytes.length >= 40);
  assert.equal(await io.size(location), BigInt(bytes.length));
  assert.deepEqual(await io.readRange(location, 8n, 32), bytes.slice(8, 40));
  await assert.rejects(io.readBounded(location, 1), /configured read limit/);

  const response = await fetch(
    'https://noaa-oar-mlwp-data.s3.us-east-1.amazonaws.com/README.txt',
    { headers: { range: 'bytes=8-39' }, signal: AbortSignal.timeout(15_000) },
  );
  assert.equal(response.status, 206);
  assert.deepEqual(
    new Uint8Array(await response.arrayBuffer()),
    bytes.slice(8, 40),
  );
});
