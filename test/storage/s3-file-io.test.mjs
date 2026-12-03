import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { createR2FileIO } from '../../dist/entrypoints/r2.js';
import { createS3FileIO } from '../../dist/entrypoints/s3.js';
import { openRangeFile } from '../../dist/io/files/file-io.js';
import {
  credentials,
  requestBytes,
  storage,
  xml,
} from './s3-file-io-fixture.mjs';

test('S3 times out stalled headers and response bodies', async (t) => {
  const server = createServer((request, reply) => {
    if (request.method === 'GET') {
      reply.writeHead(200, { 'content-length': '2' });
      reply.write('1');
    }
  }).listen(0, '127.0.0.1');
  await once(server, 'listening');
  const io = createS3FileIO({
    endpoint: `http://127.0.0.1:${server.address().port}`,
    pathStyle: true,
    credentials,
    timeoutMs: 50,
  });
  t.after(async () => {
    io.destroy();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  const location = 's3://warehouse/object';
  await assert.rejects(io.size(location, AbortSignal.timeout(5_000)), {
    name: 'TimeoutError',
    message: /socket timed out/,
  });
  await assert.rejects(io.read(location, AbortSignal.timeout(5_000)), {
    name: 'TimeoutError',
    message: /socket timed out/,
  });
});

test(
  'S3 batches deletes by bucket and deletes every key under a literal paginated prefix',
  async (t) => {
    const lists = [];
    const deletes = [];
    const server = createServer(async (request, reply) => {
      const url = new URL(request.url, 'http://fixture');
      if (request.method === 'GET' && url.searchParams.has('list-type')) {
        const prefix = url.searchParams.get('prefix');
        const token = url.searchParams.get('continuation-token');
        lists.push([prefix, token]);
        const keys = token
          ? ['logs/old#copy', 'logs/old/child']
          : ['logs/old/', 'logs/old-file'];
        const contents = keys
          .map((key) => `<Contents><Key>${key}</Key></Contents>`)
          .join('');
        reply
          .writeHead(200, xml)
          .end(
            `<ListBucketResult>${contents}${
              token
                ? '<IsTruncated>false</IsTruncated>'
                : '<IsTruncated>true</IsTruncated><NextContinuationToken>next' +
                  '</NextContinuationToken>'
            }</ListBucketResult>`,
          );
        return;
      }
      if (request.method !== 'POST' || !url.searchParams.has('delete')) {
        return reply.writeHead(400).end();
      }
      const body = (await requestBytes(request)).toString();
      const keys = [...body.matchAll(/<Key>([^<]+)<\/Key>/g)].map(
        (match) => match[1],
      );
      deletes.push([url.pathname, keys]);
      const results = keys.includes('blocked')
        ? '<Error><Key>blocked</Key><Code>AccessDenied</Code></Error>'
        : '';
      reply.writeHead(200, xml).end(`<DeleteResult>${results}</DeleteResult>`);
    }).listen(0, '127.0.0.1');
    await once(server, 'listening');
    const options = {
      endpoint: `http://127.0.0.1:${server.address().port}`,
      pathStyle: true,
      credentials,
    };
    const io = createS3FileIO({ ...options, deleteBatchSize: 2 });
    t.after(async () => {
      io.destroy();
      await new Promise((resolve) => server.close(resolve));
    });
    assert.throws(
      () => createS3FileIO({ ...options, deleteBatchSize: 1001 }),
      /delete batch size/,
    );
    await assert.rejects(
      io.deleteFiles([
        's3://warehouse/blocked',
        's3a://other/one',
        's3://warehouse/ok',
        's3://warehouse/last',
      ]),
      (error) =>
        error instanceof AggregateError &&
        /warehouse\/blocked.*AccessDenied/.test(error.errors[0]?.message),
    );
    assert.deepEqual(deletes.splice(0), [
      ['/warehouse/', ['blocked', 'ok']],
      ['/other/', ['one']],
      ['/warehouse/', ['last']],
    ]);
    await io.deletePrefix('s3://warehouse/logs/old');
    assert.deepEqual(lists, [
      ['logs/old', null],
      ['logs/old', 'next'],
    ]);
    assert.deepEqual(deletes, [
      ['/warehouse/', ['logs/old/', 'logs/old-file']],
      ['/warehouse/', ['logs/old#copy', 'logs/old/child']],
    ]);
  },
);

test(
  'S3 file I/O sends signed operations, preserves literal keys and writes immutable objects',
  async (t) => {
    const store = await storage(t);
    const io = createS3FileIO({
      endpoint: store.uri,
      pathStyle: true,
      credentials,
    });
    t.after(io.destroy);
    const key = 's3a://warehouse/location x=%2F/été.avro';
    const payload = Uint8Array.of(3, 5, 7, 11, 13);
    await io.write(key, payload);
    assert.equal(await io.size(key), 5n);
    assert.deepEqual(await io.readRange(key, 1n, 3), Uint8Array.of(5, 7, 11));
    await assert.rejects(
      io.readRange(key, 4n, 2),
      (error) => error.$metadata?.httpStatusCode === 416,
    );
    await assert.rejects(
      io.write(key, Uint8Array.of(1)),
      (error) => error.$metadata?.httpStatusCode === 412,
    );
    assert.deepEqual(await io.read(key), payload);
    for (const request of store.requests) {
      assert.equal(
        request.path,
        '/warehouse/location%20x%3D%252F/%C3%A9t%C3%A9.avro',
      );
      assert.match(request.headers.authorization, /Credential=fixture-id\//);
    }
    await io.delete(key);
    await assert.rejects(
      io.read(key),
      (error) => error.$metadata?.httpStatusCode === 404,
    );
  },
);

test(
  'R2 file I/O uses the auto region and path-style conditional writes',
  async (t) => {
    const store = await storage(t);
    const io = createR2FileIO({ s3Endpoint: store.uri, credentials });
    t.after(io.destroy);
    const key = 's3://warehouse/location x=%2F/table.parquet';
    const bytes = Uint8Array.of(1, 2, 3, 4);
    await io.write(key, bytes);
    await assert.rejects(
      io.write(key, Uint8Array.of(5)),
      (error) => error.$metadata?.httpStatusCode === 412,
    );
    assert.deepEqual(await io.readRange(key, 1n, 2), Uint8Array.of(2, 3));
    for (const { path, headers } of store.requests) {
      assert.equal(path, '/warehouse/location%20x%3D%252F/table.parquet');
      assert.match(
        headers.authorization,
        /Credential=fixture-id\/\d{8}\/auto\/s3\/aws4_request/,
      );
    }
    assert.equal(io.deleteFileIfUnchanged, undefined);
    await io.delete(key);
    assert.equal(store.files.size, 0);
  },
);

test('S3 range reads verify object length on every response', async (t) => {
  const store = await storage(t);
  const io = createS3FileIO({
    endpoint: store.uri,
    pathStyle: true,
    credentials,
  });
  t.after(io.destroy);
  const location = 's3://warehouse/checked.parquet';
  const path = '/warehouse/checked.parquet';
  store.files.set(path, Buffer.of(1, 2, 3, 4));
  const file = await openRangeFile(io, location, 4n);
  assert.deepEqual(store.requests, []);
  assert.deepEqual(await file.read(1, 2), Buffer.of(2, 3));
  store.files.set(path, Buffer.of(1, 2, 3, 4, 5));
  await assert.rejects(file.read(1, 2), /Unexpected length for data file/);
  assert.deepEqual(
    store.requests.map(({ method }) => method),
    ['GET', 'GET'],
  );
  for (const header of ['bytes 0-1/5', 'bytes 1-2/2', 'bytes 1-2/*']) {
    store.rangeHeaders.set(path, header);
    await assert.rejects(file.read(1, 2), /unexpected byte range/);
  }
  store.rangeHeaders.delete(path);
  const custom = {
    ...io,
    readRange: (location, offset, length) =>
      io.readRange(location, offset, length),
  };
  const ordinary = await openRangeFile(custom, location, 5n);
  assert.deepEqual(await ordinary.read(1, 2), Buffer.of(2, 3));
  assert.deepEqual(
    store.requests.slice(-2).map(({ method }) => method),
    ['HEAD', 'GET'],
  );
});
