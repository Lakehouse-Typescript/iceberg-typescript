import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createS3FileIO } from '../../dist/entrypoints/s3.js';
import { credentials, etag, fullPart, storage } from './s3-file-io-fixture.mjs';

test(
  'S3 multipart sends complete parts during append and exclusively publishes the final object',
  async (t) => {
    const store = await storage(t);
    const endpoint = { endpoint: store.uri, pathStyle: true, credentials };
    const compatible = createS3FileIO(endpoint);
    const io = createS3FileIO({
      ...endpoint,
      multipart: { partSizeBytes: fullPart },
    });
    t.after(compatible.destroy);
    t.after(io.destroy);
    const location = 's3://warehouse/multipart';
    const path = '/warehouse/multipart';
    assert.equal(await compatible.createWriter(location), undefined);
    assert.deepEqual(store.requests, []);

    const writer = await io.createWriter(location);
    await writer.append(Buffer.alloc(fullPart - 2, 7));
    assert.deepEqual(store.requests, []);
    const bytes = Uint8Array.of(1, 2, 3, 4);
    await writer.append(bytes);
    bytes.fill(0);
    assert.equal(store.files.has(path), false);
    assert.deepEqual(
      store.requests.map(({ method, partNumber }) => [method, partNumber]),
      [
        ['POST', 0],
        ['PUT', 1],
      ],
    );
    await writer.finish();
    const data = store.files.get(path);
    assert.equal(data.length, fullPart + 2);
    assert.equal(data[0], 7);
    assert.deepEqual([...data.subarray(fullPart - 2)], [1, 2, 3, 4]);
    assert.equal(store.requests.at(-1).headers['if-none-match'], '*');
    assert.equal(store.uploads.size, 0);

    const competing = await io.createWriter(location);
    await competing.append(Buffer.alloc(fullPart, 8));
    await assert.rejects(
      competing.finish(),
      (error) => error.$metadata?.httpStatusCode === 412,
    );
    await competing.abort();
    assert.equal(store.uploads.size, 0);
    assert.equal(store.files.get(path), data);

    const replaced = Buffer.from('later object');
    store.files.set(path, replaced);
    await writer.abort();
    await writer.abort();
    assert.equal(store.requests.at(-1).headers['if-match'], etag(data));
    assert.equal(store.files.get(path), replaced);
  },
);

test('S3 staged writes use a single conditional PUT for small objects', async (
  t) => {
  const store = await storage(t);
  const io = createS3FileIO({
    endpoint: store.uri,
    pathStyle: true,
    credentials,
    multipart: true,
  });
  t.after(io.destroy);
  const writer = await io.createWriter('s3://warehouse/small');
  await writer.append(Uint8Array.of(1, 2));
  await writer.finish();
  assert.deepEqual(
    store.requests.map(({ method }) => method),
    ['PUT'],
  );
  assert.equal(store.requests[0].headers['if-none-match'], '*');
  assert.deepEqual(store.files.get('/warehouse/small'), Buffer.of(1, 2));
  await writer.abort();
  assert.equal(store.files.size, 0);
});

test(
  'S3 custom endpoints from the SDK environment require multipart opt-in',
  async (t) => {
    const store = await storage(t);
    const previous = process.env.AWS_ENDPOINT_URL_S3;
    process.env.AWS_ENDPOINT_URL_S3 = store.uri;
    t.after(() => {
      if (previous === undefined) {
        delete process.env.AWS_ENDPOINT_URL_S3;
      } else {
        process.env.AWS_ENDPOINT_URL_S3 = previous;
      }
    });
    const location = 's3://warehouse/from-environment';
    const automatic = createS3FileIO({ pathStyle: true, credentials });
    const enabled = createS3FileIO({
      pathStyle: true,
      credentials,
      multipart: true,
    });
    t.after(automatic.destroy);
    t.after(enabled.destroy);
    assert.equal(await automatic.createWriter(location), undefined);
    const writer = await enabled.createWriter(location);
    assert.ok(writer);
    await writer.abort();
    assert.deepEqual(store.requests, []);
  },
);

test(
  'S3 multipart abort uses the upload ID after cancellation or an uncertain completion',
  async (t) => {
    const store = await storage(t);
    const io = createS3FileIO({
      endpoint: store.uri,
      pathStyle: true,
      credentials,
      multipart: { partSizeBytes: fullPart },
    });
    t.after(io.destroy);
    const controller = new AbortController();
    const reason = new Error('cancel upload');
    const part = Buffer.alloc(fullPart, 3);
    const cancelled = await io.createWriter(
      's3://warehouse/cancelled',
      controller.signal,
    );
    await cancelled.append(part);
    controller.abort(reason);
    await assert.rejects(cancelled.finish(), (error) => error === reason);
    await cancelled.abort();
    assert.deepEqual(
      store.requests
        .filter(({ method }) => method === 'DELETE')
        .map(({ uploadId }) => uploadId),
      ['1'],
    );
    assert.equal(store.files.size, 0);
    assert.equal(store.uploads.size, 0);

    store.controls.dropCompletion = true;
    const uncertain = await io.createWriter('s3://warehouse/uncertain');
    await uncertain.append(part);
    await assert.rejects(uncertain.finish());
    await uncertain.abort();
    assert.equal(store.files.get('/warehouse/uncertain').length, fullPart);
    assert.equal(store.requests.at(-1).uploadId, '2');
  },
);

test(
  'S3 multipart can cancel an in-flight part and still release the upload session',
  { timeout: 5000 },
  async (t) => {
    const store = await storage(t);
    const io = createS3FileIO({
      endpoint: store.uri,
      pathStyle: true,
      credentials,
      multipart: { partSizeBytes: fullPart },
    });
    t.after(io.destroy);
    const arrived = Promise.withResolvers();
    const release = Promise.withResolvers();
    store.controls.afterPart = async () => {
      arrived.resolve();
      await release.promise;
    };
    const controller = new AbortController();
    const reason = new Error('cancel in-flight part');
    const writer = await io.createWriter(
      's3://warehouse/in-flight',
      controller.signal,
    );
    try {
      const appending = writer.append(Buffer.alloc(fullPart, 9));
      const rejected = assert.rejects(appending, (error) => error === reason);
      await arrived.promise;
      controller.abort(reason);
      await rejected;
      await writer.abort();
      assert.equal(store.uploads.size, 0);
      assert.equal(store.files.size, 0);
    } finally {
      release.resolve();
    }
  },
);

test(
  'S3 multipart never uses a wildcard response ETag to delete an object',
  async (t) => {
    const store = await storage(t);
    store.controls.completionTag = '*';
    const io = createS3FileIO({
      endpoint: store.uri,
      pathStyle: true,
      credentials,
      multipart: { partSizeBytes: fullPart },
    });
    t.after(io.destroy);
    const writer = await io.createWriter('s3://warehouse/unverified');
    await writer.append(Buffer.alloc(fullPart));
    await assert.rejects(writer.finish(), /invalid ETag/);
    await writer.abort();
    assert.equal(store.files.get('/warehouse/unverified').length, fullPart);
    assert.ok(
      store.requests
        .filter(({ method }) => method === 'DELETE')
        .every(({ uploadId }) => uploadId === '1'),
    );
  },
);

test('S3 confirms lost PUT and multipart replies by upload ID', async (t) => {
  const store = await storage(t);
  const io = createS3FileIO({
    endpoint: store.uri,
    pathStyle: true,
    credentials,
    multipart: { partSizeBytes: fullPart },
    uploadRecovery: true,
  });
  t.after(io.destroy);

  await io.write('s3://warehouse/acknowledged', Buffer.of(1));
  assert.deepEqual(store.requests.map(({ method }) => method), ['PUT']);
  store.controls.dropPut = true;
  store.controls.headMisses = 1;
  await io.write('s3://warehouse/direct', Buffer.of(2));
  assert.deepEqual(store.files.get('/warehouse/direct'), Buffer.of(2));
  assert.deepEqual(
    store.requests.filter(({ method }) => method === 'HEAD').length,
    2,
  );
  const directWrites = store.requests.filter(
    ({ method, path }) => method === 'PUT' && path === '/warehouse/direct',
  );
  assert.equal(new Set(directWrites.map(
    ({ headers }) => headers['x-amz-meta-iceberg-upload-id'],
  )).size, 1);

  store.controls.dropCompletion = true;
  store.controls.version = 'confirmed-version';
  const writer = await io.createWriter('s3://warehouse/large');
  await writer.append(Buffer.alloc(fullPart + 1, 8));
  await writer.finish();
  assert.equal(store.files.get('/warehouse/large').length, fullPart + 1);
  await writer.abort();
  assert.equal(store.requests.at(-1).versionId, 'confirmed-version');
  assert.equal(store.files.has('/warehouse/large'), false);
});

test('S3 keeps foreign and unconfirmed objects intact', async (t) => {
  const store = await storage(t);
  const io = createS3FileIO({
    endpoint: store.uri, pathStyle: true, credentials,
    multipart: true, uploadRecovery: true,
  });
  t.after(io.destroy);
  store.files.set('/warehouse/foreign', Buffer.of(1));
  await assert.rejects(
    io.write('s3://warehouse/foreign', Buffer.of(2)),
    { icebergCode: 'FILE_ALREADY_EXISTS' },
  );
  store.controls.dropPut = true;
  store.controls.headStatus = 403;
  const writer = await io.createWriter('s3://warehouse/unknown');
  await writer.append(Buffer.of(3));
  await assert.rejects(writer.finish(), {
    icebergCode: 'FILE_WRITE_STATE_UNKNOWN',
  });
  await writer.abort();
  assert.deepEqual(store.files.get('/warehouse/foreign'), Buffer.of(1));
  assert.deepEqual(store.files.get('/warehouse/unknown'), Buffer.of(3));
  assert.ok(store.requests.every(({ method }) => method !== 'DELETE'));
});
