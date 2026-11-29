import { once } from 'node:events';
import { createServer } from 'node:http';
import { buffer } from 'node:stream/consumers';

const dfsHost = 'icebergtest.dfs.core.windows.net';

const blobHost = 'icebergtest.blob.core.windows.net';

const baseLocation = 'abfss://warehouse@' + dfsHost;

function blockStorage(files, controls, nextEtag) {
  const staged = new Map();

  async function stage(name, url, request, reply) {
    const id = url.searchParams.get('blockid');
    if (!id) {
      return reply.writeHead(400).end();
    }
    const blocks = staged.get(name) ?? new Map();
    blocks.set(id, await buffer(request));
    staged.set(name, blocks);
    if (controls.failBlock) {
      controls.failBlock = false;
      return reply.writeHead(503).end();
    }
    controls.afterBlock?.();
    return reply.writeHead(201).end();
  }

  async function commit(name, request, reply) {
    const { headers } = request;
    const list = (await buffer(request)).toString();
    if (headers['if-none-match'] !== '*') {
      return reply.writeHead(400).end();
    }
    if (files.has(name)) {
      return reply.writeHead(412).end();
    }
    const ids = Array.from(
      list.matchAll(/<Uncommitted>([^<]+)<\/Uncommitted>/g),
      (match) => match[1],
    );
    const chunks = ids.map((id) => staged.get(name)?.get(id));
    if (!chunks.length || chunks.some((chunk) => !chunk)) {
      return reply.writeHead(400).end();
    }
    const etag = nextEtag();
    files.set(name, { bytes: Buffer.concat(chunks), ids, etag });
    staged.delete(name);
    if (controls.dropCommit) {
      return reply.destroy();
    }
    return reply.writeHead(201, { etag }).end();
  }

  function list(name, reply) {
    const file = files.get(name);
    if (!file?.ids) {
      return reply.writeHead(404).end();
    }
    const ids = controls.differentList ? ['different-block'] : file.ids;
    return reply
      .writeHead(200, {
        etag: file.etag,
        'x-ms-blob-content-length': String(file.bytes.length),
      })
      .end(
        '<BlockList><CommittedBlocks>' +
          ids.map((id) => '<Block><Name>' + id + '</Name></Block>').join('') +
          '</CommittedBlocks></BlockList>',
      );
  }

  return { staged, stage, commit, list };
}

function readBlob(files, name, request, reply) {
  const { method, headers } = request;
  if (name === 'redirect') {
    return reply
      .writeHead(302, { location: '/icebergtest/warehouse/private' })
      .end();
  }
  const file = files.get(name);
  if (!file) {
    return reply.writeHead(404).end();
  }
  const encoding = file.gzip ? { 'content-encoding': 'gzip' } : {};
  const range = /^bytes=(\d+)-(\d+)$/.exec(headers.range ?? '');
  if (method === 'HEAD' || !range || name === 'ignored-range') {
    return reply
      .writeHead(200, { ...encoding, 'content-length': file.bytes.length })
      .end(method === 'HEAD' ? undefined : file.bytes);
  }
  const start = Number(range[1]);
  const end = Number(range[2]);
  const bytes = file.bytes.subarray(start, end + 1);
  return reply
    .writeHead(206, {
      ...encoding,
      'content-length': bytes.length,
      'content-range':
        'bytes ' +
        (name === 'wrong-range' ? start + 1 : start) +
        '-' +
        end +
        '/' +
        file.bytes.length,
    })
    .end(bytes);
}

async function storage(t) {
  const files = new Map();
  const requests = [];
  const rejected = new Map();
  const controls = {
    failBlock: false,
    dropCommit: false,
    differentList: false,
    afterBlock: undefined,
  };
  let version = 0;
  const nextEtag = () => '"0x' + (++version).toString(16) + '"';
  const blocks = blockStorage(files, controls, nextEtag);
  const server = createServer(async (request, reply) => {
    const url = new URL(request.url, 'http://storage.invalid');
    const { method, headers } = request;
    requests.push({ method, target: request.url, headers });
    const failure = rejected.get(url.searchParams.get('sig'));
    if (failure) {
      return reply.writeHead(403, { 'x-ms-error-code': failure }).end();
    }
    const name = decodeURIComponent(url.pathname).replace(
      /^\/icebergtest\/warehouse\//,
      '',
    );
    const comp = url.searchParams.get('comp');
    if (method === 'PUT' && comp === 'block') {
      return blocks.stage(name, url, request, reply);
    }
    if (method === 'PUT' && comp === 'blocklist') {
      return blocks.commit(name, request, reply);
    }
    if (method === 'GET' && comp === 'blocklist') {
      return blocks.list(name, reply);
    }
    if (method === 'PUT') {
      const bytes = await buffer(request);
      if (
        headers['if-none-match'] !== '*' ||
        headers['x-ms-blob-type'] !== 'BlockBlob'
      ) {
        return reply.writeHead(400).end();
      }
      if (files.has(name)) {
        return reply.writeHead(409).end();
      }
      const etag = nextEtag();
      files.set(name, { bytes, etag });
      return reply.writeHead(201, { etag }).end();
    }
    if (method === 'DELETE') {
      if (
        headers['if-match'] &&
        headers['if-match'] !== files.get(name)?.etag
      ) {
        return reply.writeHead(412).end();
      }
      return reply.writeHead(files.delete(name) ? 202 : 404).end();
    }
    return readBlob(files, name, request, reply);
  }).listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(
    () =>
      new Promise((resolve) => {
        server.close(resolve);
        server.closeAllConnections();
      }),
  );
  const endpoint = 'http://127.0.0.1:' + server.address().port + '/icebergtest';
  return {
    endpoint,
    files,
    staged: blocks.staged,
    rejected,
    requests,
    controls,
    endpoints: { [dfsHost]: endpoint },
  };
}

export { baseLocation, blobHost, dfsHost, storage };
