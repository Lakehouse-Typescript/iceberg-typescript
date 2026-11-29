import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { gzipSync } from 'node:zlib';
import { createHttpFileIO } from '../../dist/io/http/file-io.js';

const location = 'https://storage.example/object';

test('HTTP full reads cancel responses above the decoded size limit', async () => {
  const chunk = new Uint8Array(1024 * 1024);
  let canceled = false;
  const io = createHttpFileIO({
    fetch: async () => new Response(new ReadableStream({
      pull(controller) {
        controller.enqueue(chunk);
      },
      cancel() {
        canceled = true;
      },
    })),
  });
  await assert.rejects(io.read(location), /response exceeds 256 MiB/);
  assert.equal(canceled, true);
});

test('Node HTTP reads validate bodies, retry and honor cancellation', async (t) => {
  const attempts = [];
  const range = { 'content-range': 'bytes 3-4/10' };
  let connections = 0;
  let releaseStall;
  const stalled = new Promise((resolve) => { releaseStall = resolve; });
  const server = createServer((req, res) => {
    const { pathname, searchParams } = new URL(req.url, location);
    attempts.push([pathname, req.method, searchParams.get('signature')]);
    if (pathname === '/object') {
      return res.writeHead(200, { 'content-length': '2' }).end();
    }
    if (pathname === '/compressed') {
      return res.writeHead(200, { 'content-encoding': 'gzip' })
        .end(gzipSync(Uint8Array.of(4, 5)));
    }
    if (pathname === '/redirect') {
      return res.writeHead(302, { location: '/object' }).end();
    }
    if (pathname === '/oversized') {
      return res.writeHead(206, range).end(Uint8Array.of(1, 2, 3));
    }
    if (pathname === '/encoded-range') {
      return res.writeHead(206, { ...range, 'content-encoding': 'gzip' })
        .end(gzipSync(Uint8Array.of(1, 2)));
    }
    if (pathname === '/stalled') {
      res.writeHead(206, range).flushHeaders();
      res.write(Uint8Array.of(1));
      releaseStall();
      return;
    }
    assert.equal(pathname, '/range');
    assert.equal(req.headers.range, 'bytes=3-4');
    if (searchParams.get('signature') === '3') {
      res.writeHead(206, { ...range, 'content-length': '2' });
      res.write(Uint8Array.of(99), () => res.destroy());
      return;
    }
    res.writeHead(206, range);
    res.write(Uint8Array.of(1));
    res.end(Uint8Array.of(2));
  });
  server.on('connection', () => { connections++; });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.closeAllConnections();
    return new Promise((resolve) => server.close(resolve));
  });

  let signature = 0;
  const io = createHttpFileIO({
    retries: 1,
    resolve(path) {
      return `http://127.0.0.1:${server.address().port}${path}` +
        `?signature=${++signature}`;
    },
  });
  assert.equal(await io.size('/object'), 2n);
  assert.deepEqual(await io.read('/compressed'), Uint8Array.of(4, 5));
  assert.equal(connections, 1);
  assert.deepEqual(
    await io.readRange('/range', 3n, 2, 10n), Uint8Array.of(1, 2),
  );
  assert.deepEqual(attempts.slice(2), [
    ['/range', 'GET', '3'], ['/range', 'GET', '4'],
  ]);
  await assert.rejects(io.read('/redirect'), /GET returned 302/);
  await assert.rejects(io.readRange('/range', 3n, 2, 11n), /Unexpected length/);
  await assert.rejects(
    io.readRange('/oversized', 3n, 2), /unexpected byte count/,
  );
  await assert.rejects(
    io.readRange('/encoded-range', 3n, 2), /unexpected byte range/,
  );
  const controller = new AbortController();
  const pending = io.readRange('/stalled', 3n, 2, 10n, controller.signal);
  await stalled;
  const reason = new Error('Cancel native range');
  controller.abort(reason);
  await assert.rejects(pending, reason);
  assert.deepEqual(attempts.map(([path]) => path), [
    '/object', '/compressed', '/range', '/range', '/redirect', '/range',
    '/oversized', '/encoded-range', '/stalled',
  ]);
});

test('HTTP reads retry transient failures with fresh URLs', async () => {
  const methods = [];
  const io = createHttpFileIO({
    resolve(path, method) {
      methods.push(method);
      return path + '?signature=' + methods.length;
    },
    async fetch(url, { method, credentials }) {
      assert.equal(credentials, 'omit');
      const signature = Number(url.searchParams.get('signature'));
      assert.equal(signature, methods.length);
      if (signature % 2 === 1) {
        return new Response(null, { status: 503 });
      }
      return method === 'HEAD'
        ? new Response(null, { headers: { 'content-length': '2' } })
        : new Response(Uint8Array.of(1, 2));
    },
  });
  assert.deepEqual(await io.read(location), Uint8Array.of(1, 2));
  assert.equal(await io.size(location), 2n);
  assert.deepEqual(methods, ['GET', 'GET', 'HEAD', 'HEAD']);
});

test('an interrupted HTTP range response retries the whole range', async () => {
  const range = [];
  const io = createHttpFileIO({
    async fetch(_url, { headers }) {
      range.push(headers.range);
      const body =
        range.length === 1
          ? new ReadableStream({
              start(controller) {
                controller.enqueue(Uint8Array.of(99));
              },
              pull(controller) {
                controller.error(new TypeError('Connection lost'));
              },
            })
          : Uint8Array.of(1, 2);
      return new Response(body, {
        status: 206,
        headers: { 'content-range': 'bytes 3-4/10', 'content-length': '2' },
      });
    },
  });
  const bytes = await io.readRange(location, 3n, 2, 10n);
  assert.deepEqual(bytes, Uint8Array.of(1, 2));
  assert.deepEqual(range, ['bytes=3-4', 'bytes=3-4']);
});

test('HTTP retries respect the limit and honor cancellation', async () => {
  for (const retries of [0, 1, undefined]) {
    let requests = 0;
    const io = createHttpFileIO({
      retries,
      async fetch() {
        requests++;
        return new Response(null, { status: 503 });
      },
    });
    await assert.rejects(io.read(location), /HTTP storage GET returned 503/);
    assert.equal(requests, 1 + (retries ?? 3));
  }

  let requests = 0;
  const controller = new AbortController();
  const reason = new Error('Cancelled');
  const io = createHttpFileIO({
    async fetch() {
      requests++;
      const body = new ReadableStream({
        cancel() {
          setTimeout(() => controller.abort(reason), 0);
        },
      });
      return new Response(body, { status: 503 });
    },
  });
  await assert.rejects(io.read(location, controller.signal), reason);
  assert.equal(requests, 1);
});

test('HTTP PUT retries keep the create-only precondition', async () => {
  const bytes = Uint8Array.of(7, 8);
  for (const loseReply of [false, true]) {
    let requests = 0;
    let stored;
    const io = createHttpFileIO({
      writable: true,
      async fetch(_url, { method, headers, body }) {
        assert.equal(method, 'PUT');
        assert.equal(headers['if-none-match'], '*');
        assert.deepEqual(body, bytes);
        if (++requests === 1) {
          if (loseReply) {
            stored = body;
            throw new TypeError('Response lost');
          }
          return new Response(null, { status: 503 });
        }
        if (stored) {
          return new Response(null, { status: 412 });
        }
        stored = body;
        return new Response(null, { status: 201 });
      },
    });
    if (loseReply) {
      await assert.rejects(io.write(location, bytes), /PUT returned 412/);
    } else {
      await io.write(location, bytes);
    }
    assert.equal(requests, 2);
    assert.deepEqual(stored, bytes);
  }
});

test(
  'HTTP storage keeps malformed ranges and DELETE failures terminal',
  async () => {
    const requests = [];
    const io = createHttpFileIO({
      writable: true,
      async fetch(_url, { method }) {
        requests.push(method);
        return method === 'DELETE'
          ? new Response(null, { status: 503 })
          : new Response(Uint8Array.of(1), { status: 206 });
      },
    });
    await assert.rejects(
      io.readRange(location, 0n, 1),
      /unexpected byte range/,
    );
    await assert.rejects(io.delete(location), /DELETE returned 503/);
    assert.deepEqual(requests, ['GET', 'DELETE']);
  },
);
