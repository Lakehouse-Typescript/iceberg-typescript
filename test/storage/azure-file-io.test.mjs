import assert from 'node:assert/strict';
import { test } from 'node:test';
import { gzipSync } from 'node:zlib';
import {
  AzureFileIOError,
  createAzureFileIO,
} from '../../dist/entrypoints/azure.js';
import { openRangeFile } from '../../dist/io/files/file-io.js';
import {
  baseLocation,
  blobHost,
  dfsHost,
  storage,
} from './azure-file-io-fixture.mjs';

test(
  'Azure Blob file I/O preserves names and stored bytes and creates immutable objects',
  async (t) => {
    const store = await storage(t);
    const path = baseLocation + '/nested/café%2F encoded?#';
    const io = createAzureFileIO({
      endpoints: store.endpoints,
      credentials: { sasToken: '?sv=2024-11-04&sig=a%2Bb%3D' },
    });
    await io.write(path, Uint8Array.of(1, 2, 3, 4));
    assert.equal(await io.size(path), 4n);
    assert.deepEqual(
      await io.readRange(
        path.replace(
          'abfss://warehouse@' + dfsHost,
          'wasbs://warehouse@' + blobHost,
        ),
        1n,
        2,
      ),
      Buffer.from([2, 3]),
    );
    assert.deepEqual(await io.readRange(path, 4n, 0), new Uint8Array());
    await assert.rejects(
      io.write(path, Uint8Array.of(8)),
      (error) => error instanceof AzureFileIOError && error.status === 409,
    );
    assert.deepEqual(await io.read(path), Buffer.from([1, 2, 3, 4]));
    const first = store.requests[0];
    assert.equal(
      first.target,
      '/icebergtest/warehouse/nested/caf%C3%A9%252F%20encoded%3F%23?sv=' +
        '2024-11-04&sig=a%2Bb%3D',
    );
    assert.ok(
      store.requests.every(
        (request) => request.headers.authorization === undefined,
      ),
    );
    const compressed = gzipSync('stored Iceberg bytes');
    store.files.set('gzip', { bytes: compressed, gzip: true });
    assert.deepEqual(await io.read(baseLocation + '/gzip'), compressed);
    assert.deepEqual(
      await io.readRange(baseLocation + '/gzip', 4n, 5),
      compressed.subarray(4, 9),
    );
    for (const name of ['ignored-range', 'wrong-range']) {
      store.files.set(name, { bytes: compressed });
    }
    await assert.rejects(
      io.readRange(baseLocation + '/wrong-range', 0n, 2),
      /unexpected byte range/,
    );
    await assert.rejects(
      io.readRange(baseLocation + '/ignored-range', 0n, 2),
      (error) => error.status === 200,
    );
    await assert.rejects(
      io.read(baseLocation + '/redirect'),
      (error) => error.status === 302,
    );
    assert.ok(
      store.requests.every((request) => !request.target.includes('/private')),
    );
    await io.delete(path);
    await io.delete(path);
    await assert.rejects(io.read(path), (error) => error.status === 404);

    const tokenIO = createAzureFileIO({
      endpoints: store.endpoints,
      credentials: async (location) => {
        assert.equal(location, baseLocation + '/gzip');
        return { token: 'explicit-storage-token' };
      },
    });
    await tokenIO.read(baseLocation + '/gzip');
    assert.equal(
      store.requests.at(-1).headers.authorization,
      'Bearer explicit-storage-token',
    );
    assert.equal(
      await tokenIO.size(baseLocation + '/gzip'),
      BigInt(compressed.length),
    );
    await assert.rejects(
      io.read('abfss://warehouse@unknown.evil.example/file'),
      /requires explicit configuration/,
    );
    await assert.rejects(
      io.read(baseLocation + '/folder/../other'),
      /Invalid Azure object location/,
    );
    const changedObject = createAzureFileIO({
      endpoints: store.endpoints,
      credentials: { sasToken: 'sig=dummy&versionid=other' },
    });
    await assert.rejects(
      changedObject.read(baseLocation + '/gzip'),
      /Invalid Azure SAS token/,
    );
  },
);

test('Azure Blob range reads verify the stored blob length', async (t) => {
  const store = await storage(t);
  const io = createAzureFileIO({ endpoints: store.endpoints });
  const location = baseLocation + '/checked.parquet';
  store.files.set('checked.parquet', { bytes: Buffer.of(1, 2, 3, 4) });
  const file = await openRangeFile(io, location, 4n);
  assert.deepEqual(store.requests, []);
  assert.deepEqual(await file.read(1, 2), Buffer.of(2, 3));
  store.files.set('checked.parquet', { bytes: Buffer.of(1, 2, 3, 4, 5) });
  await assert.rejects(file.read(1, 2), /Unexpected length for data file/);
  assert.deepEqual(
    store.requests.map(({ method }) => method),
    ['GET', 'GET'],
  );
});

test(
  'Azure block writes stream in order and commit only if the blob name is absent',
  async (t) => {
    const store = await storage(t);
    const location = baseLocation + '/blocks';
    const config = {
      endpoints: store.endpoints,
      credentials: { sasToken: 'sp=w&sig=block-token' },
    };
    const disabled = createAzureFileIO(config);
    assert.equal(await disabled.createWriter(location), undefined);
    const createOnly = createAzureFileIO({
      ...config,
      blockUpload: true,
      credentials: { sasToken: 'sp=c&sig=create-only' },
    });
    assert.equal(await createOnly.createWriter(location), undefined);
    assert.deepEqual(store.requests, []);
    const io = createAzureFileIO({
      ...config,
      blockUpload: { blockSizeBytes: 4 },
    });
    const writer = await io.createWriter(location);
    const contender = await io.createWriter(location);
    await writer.append(Buffer.of(1, 2, 3));
    assert.deepEqual(store.requests, []);
    const tail = Buffer.of(4, 5, 6, 7, 8, 9);
    await writer.append(tail);
    tail.fill(0);
    await contender.append(Buffer.of(10, 11, 12, 13));
    assert.equal(store.files.size, 0);
    const ids = [...store.staged.get('blocks').keys()];
    assert.equal(new Set(ids).size, 3);
    assert.equal(new Set(ids.map((id) => id.length)).size, 1);
    assert.ok(
      store.requests.every(
        ({ target }) =>
          target.includes('comp=block&blockid=') &&
          target.endsWith('sp=w&sig=block-token'),
      ),
    );
    await writer.finish();
    assert.equal(store.requests.at(-1).headers['if-none-match'], '*');
    const original = store.files.get('blocks');
    assert.deepEqual(original.bytes, Buffer.of(1, 2, 3, 4, 5, 6, 7, 8, 9));
    await assert.rejects(contender.finish(), (error) =>
      [400, 412].includes(error.status),
    );
    const count = store.requests.length;
    await contender.abort();
    assert.equal(store.requests.length, count);
    assert.equal(store.files.get('blocks'), original);
    const replacement = { bytes: Buffer.of(42), etag: '"different-etag"' };
    store.files.set('blocks', replacement);
    await writer.abort();
    await writer.abort();
    assert.equal(store.requests.at(-1).headers['if-match'], original.etag);
    assert.equal(store.files.get('blocks'), replacement);
  },
);

test(
  'Azure retries the same block and can prove ownership after a lost commit response',
  async (t) => {
    const store = await storage(t);
    store.controls.failBlock = true;
    store.controls.dropCommit = true;
    const io = createAzureFileIO({
      endpoints: store.endpoints,
      blockUpload: { blockSizeBytes: 4 },
    });
    const writer = await io.createWriter(baseLocation + '/recover');
    await writer.append(Buffer.of(1, 2, 3, 4, 5));
    assert.equal(store.requests[0].target, store.requests[1].target);
    await writer.finish();
    assert.ok(
      store.requests
        .at(-1)
        .target.endsWith('?comp=blocklist&blocklisttype=committed'),
    );
    assert.deepEqual(
      store.files.get('recover').bytes,
      Buffer.of(1, 2, 3, 4, 5),
    );
    await writer.abort();
    assert.equal(store.files.size, 0);
  },
);

test(
  'Azure leaves unverified and uncommitted data alone when a staged writer aborts',
  async (t) => {
    const store = await storage(t);
    const controller = new AbortController();
    const reason = new Error('cancel Azure blocks');
    const blockUpload = { blockSizeBytes: 4 };
    const io = createAzureFileIO({ endpoints: store.endpoints, blockUpload });
    const cancelled = await io.createWriter(
      baseLocation + '/cancelled',
      controller.signal,
    );
    await cancelled.append(Buffer.of(1, 2, 3, 4));
    controller.abort(reason);
    await assert.rejects(cancelled.finish(), (error) => error === reason);
    await cancelled.abort();
    assert.equal(store.requests.length, 1);
    assert.equal(store.files.size, 0);
    assert.equal(store.staged.get('cancelled').size, 1);

    store.controls.dropCommit = true;
    store.controls.differentList = true;
    const unknown = await io.createWriter(baseLocation + '/unverified');
    await unknown.append(Buffer.of(5, 6, 7, 8));
    await assert.rejects(unknown.finish(), { code: 'ECONNRESET' });
    await unknown.abort();
    assert.deepEqual(
      store.files.get('unverified').bytes,
      Buffer.of(5, 6, 7, 8),
    );
    assert.ok(store.requests.every(({ method }) => method !== 'DELETE'));
  },
);

test('Azure small staged writes keep the single conditional PUT path', async (
  t) => {
  const store = await storage(t);
  const io = createAzureFileIO({
    endpoints: store.endpoints,
    blockUpload: { blockSizeBytes: 4 },
  });
  const writer = await io.createWriter(baseLocation + '/small');
  await writer.append(Buffer.of(42));
  await writer.finish();
  assert.deepEqual(
    store.requests.map(({ method, target, headers }) => [
      method,
      target,
      headers['if-none-match'],
    ]),
    [['PUT', '/icebergtest/warehouse/small', '*']],
  );
  await writer.abort();
  assert.equal(store.files.size, 0);
});
