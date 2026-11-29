import { once } from 'node:events';
import { createServer } from 'node:http';

const chunkSize = 256 * 1024;

const bytesOf = async (request) =>
  Buffer.concat(await Array.fromAsync(request));

function resumableUploads(files, controls, save) {
  const sessions = new Map();
  let nextSession = 0;
  const progress = (reply, bytes) =>
    reply
      .writeHead(
        308,
        bytes.length ? { range: 'bytes=0-' + (bytes.length - 1) } : {},
      )
      .end();

  function open(name, url) {
    const session = String(++nextSession);
    sessions.set(session, { name, bytes: Buffer.alloc(0) });
    const location = controls.foreignSession
      ? 'https://untrusted.invalid/session'
      : url.pathname + '?upload_id=' + session;
    return location;
  }

  async function handle(sessionId, bucket, request, reply) {
    const { method, headers } = request;
    const session = sessions.get(sessionId);
    if (!session) {
      return reply.writeHead(404).end();
    }
    if (method === 'DELETE') {
      if (session.complete) {
        return reply.writeHead(404).end();
      }
      sessions.delete(sessionId);
      return reply.writeHead(499).end();
    }
    if (method !== 'PUT') {
      return reply.writeHead(405).end();
    }
    const range = headers['content-range'];
    if (session.complete) {
      return reply.writeHead(200).end(JSON.stringify(session.complete));
    }
    if (range?.startsWith('bytes */')) {
      return progress(reply, session.bytes);
    }
    const positions = /^bytes (\d+)-(\d+)\/(\*|\d+)$/.exec(range ?? '');
    const body = await bytesOf(request);
    const start = Number(positions?.[1]);
    const end = Number(positions?.[2]) + 1;
    if (
      !positions ||
      start > session.bytes.length ||
      end !== start + body.length
    ) {
      return reply.writeHead(400).end();
    }
    if (controls.interruptAt !== undefined) {
      session.bytes = Buffer.concat([
        session.bytes,
        body.subarray(0, controls.interruptAt),
      ]);
      controls.interruptAt = undefined;
      return reply.writeHead(503).end();
    }
    session.bytes = Buffer.concat([
      session.bytes,
      body.subarray(session.bytes.length - start),
    ]);
    if (positions[3] === '*') {
      return progress(reply, session.bytes);
    }
    if (session.bytes.length !== Number(positions[3])) {
      return reply.writeHead(400).end();
    }
    if (files.has(bucket + '/' + session.name)) {
      return reply.writeHead(412).end();
    }
    session.complete = save(bucket, session.name, session.bytes);
    if (controls.dropFinal) {
      return reply.destroy();
    }
    return reply.writeHead(200).end(JSON.stringify(session.complete));
  }

  return { sessions, open, handle };
}

function readObject(files, key, name, url, headers, reply) {
  if (name === 'redirect') {
    return reply
      .writeHead(302, { location: '/storage/v1/b/iceberg/o/private' })
      .end();
  }
  const file = files.get(key);
  if (!file) {
    return reply.writeHead(404).end();
  }
  if (url.searchParams.get('alt') !== 'media') {
    return reply
      .writeHead(200)
      .end(JSON.stringify({ size: String(file.bytes.length) }));
  }
  const content = file.gzip ? { 'content-encoding': 'gzip' } : {};
  const range = /^bytes=(\d+)-(\d+)$/.exec(headers.range ?? '');
  if (!range || name === 'ignore-range') {
    return reply
      .writeHead(200, { ...content, 'content-length': file.bytes.length })
      .end(file.bytes);
  }
  const start = Number(range[1]);
  const end = Number(range[2]);
  if (end >= file.bytes.length) {
    return reply.writeHead(416).end();
  }
  const bytes = file.bytes.subarray(start, end + 1);
  return reply
    .writeHead(206, {
      ...content,
      'content-length': bytes.length,
      'content-range': `bytes ${start}-${end}/${file.bytes.length}`,
    })
    .end(bytes);
}

async function storage(t) {
  const files = new Map();
  const requests = [];
  const expired = new Set();
  const controls = {
    foreignSession: false,
    interruptAt: undefined,
    dropFinal: false,
  };
  let nextGeneration = 0;
  const save = (bucket, name, bytes) => {
    const generation = String(++nextGeneration);
    files.set(bucket + '/' + name, { bytes, generation });
    return { bucket, name, size: String(bytes.length), generation };
  };
  const uploads = resumableUploads(files, controls, save);
  const server = createServer(async (request, reply) => {
    const url = new URL(request.url, 'http://storage.invalid');
    const { method, headers } = request;
    const route = /^(\/upload)?\/storage\/v1\/b\/([^/]+)\/o(?:\/(.*))?$/.exec(
      url.pathname,
    );
    if (!route) {
      return reply.writeHead(404).end();
    }
    const [, upload, bucket, object] = route;
    const sessionId = url.searchParams.get('upload_id');
    requests.push({ method, url, headers });
    if (expired.has(headers.authorization)) {
      return reply.writeHead(401).end();
    }
    if (sessionId) {
      return uploads.handle(sessionId, bucket, request, reply);
    }
    const name = upload
      ? url.searchParams.get('name')
      : decodeURIComponent(object);
    const key = bucket + '/' + name;
    if (method === 'POST') {
      const bytes = await bytesOf(request);
      if (url.searchParams.get('ifGenerationMatch') !== '0') {
        return reply.writeHead(400).end();
      }
      if (url.searchParams.get('uploadType') === 'resumable') {
        const location = uploads.open(name, url);
        return reply.writeHead(200, { location }).end();
      }
      if (url.searchParams.get('uploadType') !== 'media') {
        return reply.writeHead(400).end();
      }
      if (files.has(key)) {
        return reply.writeHead(412).end();
      }
      return reply
        .writeHead(200)
        .end(JSON.stringify(save(bucket, name, bytes)));
    }
    if (method === 'DELETE') {
      const expected = url.searchParams.get('ifGenerationMatch');
      if (expected && files.get(key)?.generation !== expected) {
        return reply.writeHead(412).end();
      }
      return reply.writeHead(files.delete(key) ? 204 : 404).end();
    }
    return readObject(files, key, name, url, headers, reply);
  }).listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(
    () =>
      new Promise((resolve) => {
        server.close(resolve);
        server.closeAllConnections();
      }),
  );
  return {
    endpoint: `http://127.0.0.1:${server.address().port}`,
    files,
    requests,
    expired,
    sessions: uploads.sessions,
    controls,
  };
}

export { chunkSize, storage };
