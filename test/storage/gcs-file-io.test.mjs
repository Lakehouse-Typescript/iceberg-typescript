import assert from 'node:assert/strict';
import { test } from 'node:test';
import { gzipSync } from 'node:zlib';
import { createGcsFileIO } from '../../dist/entrypoints/gcs.js';
import { openRangeFile } from '../../dist/io/files/file-io.js';
import { chunkSize, storage } from './gcs-file-io-fixture.mjs';

const kmsKeyName =
  'projects/test/locations/us/keyRings/iceberg/cryptoKeys/data';

test(
  'GCS file I/O preserves object names and encoded bytes and enforces generation preconditions',
  async (t) => {
    const store = await storage(t);
    const io = createGcsFileIO({
      endpoint: store.endpoint,
      token: async () => 'storage-token',
      userProject: 'billing-project',
      kmsKeyName,
    });
    const file = 'gs://iceberg/folder/café%2F data';
    const bytes = Uint8Array.of(1, 2, 3, 4);
    await io.write(file, bytes);
    assert.equal(await io.size(file), 4n);
    assert.deepEqual(await io.readRange(file, 1n, 2), Buffer.from([2, 3]));
    await assert.rejects(
      io.write(file, Uint8Array.of(9)),
      (error) => error.name === 'GcsFileIOError' && error.status === 412,
    );
    assert.deepEqual(await io.read(file), Buffer.from(bytes));
    assert.equal(
      store.requests[0].url.searchParams.get('name'),
      'folder/café%2F data',
    );
    assert.equal(
      store.requests[0].url.searchParams.get('kmsKeyName'), kmsKeyName,
    );
    assert.ok(store.requests.slice(1).every(({ url, method }) =>
      url.searchParams.get('kmsKeyName') ===
        (method === 'POST' ? kmsKeyName : null)
    ));
    assert.equal(
      store.requests[0].headers['content-type'],
      'application/octet-stream',
    );
    assert.equal(
      store.requests[1].url.pathname,
      '/storage/v1/b/iceberg/o/folder%2Fcaf%C3%A9%252F%20data',
    );
    await io.delete(file);
    await io.delete(file);
    await assert.rejects(io.read(file), (error) => error.status === 404);

    const zip = gzipSync('preserve stored bytes');
    store.files.set('iceberg/gzip', { bytes: zip, gzip: true });
    assert.deepEqual(await io.read('gs://iceberg/gzip'), zip);
    assert.deepEqual(
      await io.readRange('gs://iceberg/gzip', 0n, 2),
      zip.subarray(0, 2),
    );
    assert.equal(store.requests.at(-1).headers['accept-encoding'], 'gzip');
    store.files.set('iceberg/ignore-range', { bytes: Buffer.from(bytes) });
    await assert.rejects(
      io.readRange('gs://iceberg/ignore-range', 1n, 2),
      /unexpected byte range/,
    );
    await assert.rejects(
      io.read('gs://iceberg/redirect'),
      (error) => error.status === 302,
    );
    assert.equal(
      store.requests.at(-1).url.pathname,
      '/storage/v1/b/iceberg/o/redirect',
    );
    assert.ok(
      store.requests.every(
        (item) =>
          item.headers.authorization === 'Bearer storage-token' &&
          item.url.searchParams.get('userProject') === 'billing-project',
      ),
    );
  },
);

test('GCS range reads verify the stored object length', async (t) => {
  const store = await storage(t);
  const io = createGcsFileIO({ endpoint: store.endpoint });
  const location = 'gs://iceberg/checked.parquet';
  store.files.set('iceberg/checked.parquet', { bytes: Buffer.of(1, 2, 3, 4) });
  const file = await openRangeFile(io, location, 4n);
  assert.deepEqual(store.requests, []);
  assert.deepEqual(await file.read(1, 2), Buffer.of(2, 3));
  store.files.set('iceberg/checked.parquet', {
    bytes: Buffer.of(1, 2, 3, 4, 5),
  });
  await assert.rejects(file.read(1, 2), /Unexpected length for data file/);
  assert.deepEqual(
    store.requests.map(({ url }) => url.searchParams.get('alt')),
    ['media', 'media'],
  );
});

test(
  'GCS resumable writes keep the final full chunk and complete under the create-only precondition',
  async (t) => {
    const store = await storage(t);
    const config = {
      endpoint: store.endpoint,
      token: 'upload-token',
      userProject: 'bill-me',
      kmsKeyName,
    };
    const location = 'gs://iceberg/two-blocks';
    assert.equal(
      await createGcsFileIO(config).createWriter(location),
      undefined,
    );
    const io = createGcsFileIO({
      ...config,
      resumable: { chunkSizeBytes: chunkSize },
    });
    const writer = await io.createWriter(location);
    const competitor = await io.createWriter(location);
    const first = Buffer.alloc(chunkSize, 2);
    const second = Buffer.alloc(chunkSize, 5);
    await writer.append(first);
    assert.deepEqual(store.requests, []);
    await writer.append(second);
    await competitor.append(Buffer.alloc(2 * chunkSize, 7));
    first.fill(0);
    second.fill(0);
    assert.equal(store.files.size, 0);
    await writer.finish();
    const original = store.files.get('iceberg/two-blocks');
    assert.equal(original.bytes.length, 2 * chunkSize);
    assert.equal(original.bytes[chunkSize - 1], 2);
    assert.equal(original.bytes[chunkSize], 5);
    await assert.rejects(competitor.finish(), (error) => error.status === 412);
    await competitor.abort();
    assert.equal(store.files.get('iceberg/two-blocks'), original);
    const init = store.requests.find(({ method }) => method === 'POST');
    assert.equal(init.url.searchParams.get('ifGenerationMatch'), '0');
    assert.equal(init.url.searchParams.get('userProject'), 'bill-me');
    assert.equal(init.url.searchParams.get('kmsKeyName'), kmsKeyName);
    assert.equal(init.headers.authorization, 'Bearer upload-token');
    const put = store.requests.filter(
      ({ method, url }) =>
        method === 'PUT' && url.searchParams.get('upload_id') === '1',
    );
    assert.ok(put.every(({ url }) => !url.searchParams.has('kmsKeyName')));
    assert.deepEqual(
      put.map(({ headers }) => [
        headers['content-range'],
        headers.authorization,
      ]),
      [
        [`bytes 0-${chunkSize - 1}/*`, undefined],
        [`bytes ${chunkSize}-${2 * chunkSize - 1}/${2 * chunkSize}`, undefined],
      ],
    );
    const replacement = {
      bytes: Buffer.of(8),
      generation: 'different-generation',
    };
    store.files.set('iceberg/two-blocks', replacement);
    await writer.abort();
    await writer.abort();
    assert.equal(
      store.requests.at(-1).url.searchParams.get('ifGenerationMatch'),
      original.generation,
    );
    assert.equal(store.files.get('iceberg/two-blocks'), replacement);
  },
);

test(
  'GCS resumable writes recover from partial progress and an uncertain final response',
  async (t) => {
    const store = await storage(t);
    store.controls.interruptAt = chunkSize;
    store.controls.dropFinal = true;
    const io = createGcsFileIO({
      endpoint: store.endpoint,
      resumable: { chunkSizeBytes: 2 * chunkSize },
    });
    const writer = await io.createWriter('gs://iceberg/resume');
    const bytes = Buffer.concat([
      Buffer.alloc(chunkSize, 3),
      Buffer.alloc(chunkSize, 9),
      Buffer.of(4),
    ]);
    await writer.append(bytes);
    await writer.finish();
    const ranges = store.requests
      .filter(({ method }) => method === 'PUT')
      .map(({ headers }) => headers['content-range']);
    assert.deepEqual(ranges, [
      `bytes 0-${2 * chunkSize - 1}/*`,
      'bytes */*',
      `bytes ${chunkSize}-${2 * chunkSize - 1}/*`,
      `bytes ${2 * chunkSize}-${2 * chunkSize}/${bytes.length}`,
      `bytes */${bytes.length}`,
    ]);
    assert.deepEqual(store.files.get('iceberg/resume').bytes, bytes);
    await writer.abort();
    assert.equal(store.files.size, 0);
  },
);

test(
  'GCS cancellation closes the session and an unverified completion only cancels its own session',
  async (t) => {
    const store = await storage(t);
    const controller = new AbortController();
    const cancelled = createGcsFileIO({
      endpoint: store.endpoint,
      signal: controller.signal,
      resumable: { chunkSizeBytes: chunkSize },
    });
    const pending = await cancelled.createWriter('gs://iceberg/cancelled');
    await pending.append(Buffer.alloc(chunkSize + 1));
    const reason = new Error('cancel GCS upload');
    controller.abort(reason);
    await assert.rejects(pending.finish(), (error) => error === reason);
    await pending.abort();
    assert.equal(store.sessions.size, 0);
    assert.equal(store.files.size, 0);

    const io = createGcsFileIO({
      endpoint: store.endpoint,
      resumable: { chunkSizeBytes: chunkSize, retries: 0 },
    });
    store.controls.dropFinal = true;
    const unknown = await io.createWriter('gs://iceberg/unverified');
    await unknown.append(Buffer.alloc(chunkSize + 1));
    await assert.rejects(unknown.finish(), /did not confirm/);
    await unknown.abort();
    assert.equal(store.requests.at(-1).url.searchParams.get('upload_id'), '2');
    assert.equal(
      store.files.get('iceberg/unverified').bytes.length,
      chunkSize + 1,
    );
  },
);

test(
  'small staged GCS writes use one media upload and reject a foreign resumable URL',
  async (t) => {
    const store = await storage(t);
    const io = createGcsFileIO({
      endpoint: store.endpoint,
      token: 'upload-token',
      resumable: { chunkSizeBytes: chunkSize },
    });
    const small = await io.createWriter('gs://iceberg/small');
    await small.append(Uint8Array.of(42));
    await small.finish();
    assert.deepEqual(
      store.requests.map(({ method, url }) => [
        method,
        url.searchParams.get('uploadType'),
      ]),
      [['POST', 'media']],
    );
    await small.abort();
    assert.equal(store.files.size, 0);
    store.controls.foreignSession = true;
    const unsafe = await io.createWriter('gs://iceberg/foreign');
    await assert.rejects(
      unsafe.append(Buffer.alloc(chunkSize + 1)),
      /outside the configured endpoint/,
    );
    await unsafe.abort();
    assert.deepEqual(
      store.requests.map(({ method }) => method),
      ['POST', 'DELETE', 'POST'],
    );
  },
);
