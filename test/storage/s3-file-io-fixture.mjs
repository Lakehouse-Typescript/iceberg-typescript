import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { stringifyIcebergJson } from '../../dist/index.js';

const credentials = {
  accessKeyId: 'fixture-id',
  secretAccessKey: 'fixture-secret',
};

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

const id = { namespace: ['test'], name: 'events' };

const catalogRoute = '/v1/namespaces/test/tables/events';

const response = (body) => new Response(stringifyIcebergJson(body));

const vendor = (prefix, key, extra = {}) => ({
  prefix,
  config: {
    's3.access-key-id': key,
    's3.secret-access-key': 'fixture-secret',
    's3.session-token': key + '-token',
    ...extra,
  },
});

const fullPart = 5 * 1024 ** 2;

const etag = (bytes) =>
  '"' + createHash('md5').update(bytes).digest('hex') + '"';

const xml = { 'content-type': 'application/xml' };

async function requestBytes(request) {
  return Buffer.concat(await Array.fromAsync(request));
}

async function storage(t) {
  const files = new Map();
  const uploads = new Map();
  const markers = new Map();
  const rangeHeaders = new Map();
  const expiredTokens = new Set();
  const requests = [];
  const controls = {
    dropCompletion: false,
    dropPut: false,
    headStatus: undefined,
    headMisses: 0,
    version: undefined,
    afterPart: undefined,
    completionTag: undefined,
  };
  let nextUpload = 0;
  const server = createServer(async (request, reply) => {
    const { pathname: path, searchParams } = new URL(
      request.url,
      'http://fixture',
    );
    const { method, headers } = request;
    const uploadId = searchParams.get('uploadId');
    const partNumber = Number(searchParams.get('partNumber'));
    requests.push({
      path,
      method,
      headers,
      uploadId,
      versionId: searchParams.get('versionId'),
      partNumber,
      opensUpload: searchParams.has('uploads'),
      port: request.socket.remotePort,
    });
    if (expiredTokens.has(headers['x-amz-security-token'])) {
      return reply
        .writeHead(403, xml)
        .end(
          '<Error><Code>ExpiredToken</Code><Message>Expired</Message></Error>',
        );
    }
    if (method === 'POST' && searchParams.has('uploads')) {
      const id = String(++nextUpload);
      uploads.set(id, {
        path,
        parts: new Map(),
        marker: headers['x-amz-meta-iceberg-upload-id'],
      });
      return reply
        .writeHead(200, xml)
        .end(
          `<InitiateMultipartUploadResult><UploadId>${
            id}</UploadId></InitiateMultipartUploadResult>`,
        );
    }
    if (uploadId) {
      const upload = uploads.get(uploadId);
      if (!upload || upload.path !== path) {
        return reply
          .writeHead(404, xml)
          .end(
            '<Error><Code>NoSuchUpload</Code><Message>Unknown ' +
              'upload</Message></Error>',
          );
      }
      if (method === 'DELETE') {
        uploads.delete(uploadId);
        return reply.writeHead(204).end();
      }
      if (method === 'PUT') {
        const bytes = await requestBytes(request);
        upload.parts.set(partNumber, bytes);
        await controls.afterPart?.(partNumber);
        return reply.writeHead(200, { etag: etag(bytes) }).end();
      }
      if (method === 'POST') {
        const body = (await requestBytes(request)).toString();
        if (headers['if-none-match'] !== '*') {
          return reply.writeHead(400).end();
        }
        if (files.has(path)) {
          return reply
            .writeHead(412, xml)
            .end(
              '<Error><Code>PreconditionFailed</Code><Message>Object ' +
                'exists</Message></Error>',
            );
        }
        const numbers = Array.from(
          body.matchAll(/<PartNumber>(\d+)<\/PartNumber>/g),
          (match) => Number(match[1]),
        );
        const parts = numbers.map((number) => upload.parts.get(number));
        if (
          !parts.length ||
          parts.some(
            (part, index) =>
              !part || (index < parts.length - 1 && part.length < fullPart),
          )
        ) {
          return reply
            .writeHead(400, xml)
            .end(
              '<Error><Code>InvalidPart</Code><Message>Invalid ' +
                'parts</Message></Error>',
            );
        }
        const bytes = Buffer.concat(parts);
        uploads.delete(uploadId);
        files.set(path, bytes);
        markers.set(path, upload.marker);
        if (controls.dropCompletion) {
          return reply.destroy();
        }
        const tag = controls.completionTag ?? etag(bytes);
        return reply
          .writeHead(200, xml)
          .end(
            `<CompleteMultipartUploadResult><ETag>${
              tag}</ETag></CompleteMultipartUploadResult>`,
          );
      }
    }
    if (method === 'PUT') {
      const bytes = await requestBytes(request);
      if (headers['if-none-match'] !== '*') {
        return reply.writeHead(400).end();
      }
      if (files.has(path)) {
        return reply.writeHead(412).end();
      }
      files.set(path, bytes);
      markers.set(path, headers['x-amz-meta-iceberg-upload-id']);
      if (controls.dropPut) {
        return reply.destroy();
      }
      return reply.writeHead(200, { etag: etag(bytes) }).end();
    }
    if (method === 'DELETE') {
      const bytes = files.get(path);
      if (
        headers['if-match'] &&
        (!bytes || headers['if-match'] !== etag(bytes))
      ) {
        return reply.writeHead(412).end();
      }
      files.delete(path);
      markers.delete(path);
      return reply.writeHead(204).end();
    }
    const bytes = files.get(path);
    if (!bytes) {
      return reply.writeHead(404).end();
    }
    if (method === 'HEAD') {
      if (controls.headStatus) {
        return reply.writeHead(controls.headStatus).end();
      }
      if (controls.headMisses > 0) {
        controls.headMisses--;
        return reply.writeHead(404).end();
      }
      return reply.writeHead(200, {
        'content-length': bytes.length,
        etag: etag(bytes),
        ...(markers.get(path) && {
          'x-amz-meta-iceberg-upload-id': markers.get(path),
        }),
        ...(controls.version && { 'x-amz-version-id': controls.version }),
      }).end();
    }
    const match = /^bytes=(\d+)-(\d+)$/.exec(headers.range ?? '');
    if (!match) {
      return reply
        .writeHead(200, { 'content-length': bytes.length })
        .end(bytes);
    }
    const start = Number(match[1]);
    const last = Number(match[2]);
    if (last >= bytes.length) {
      return reply.writeHead(416).end();
    }
    const slice = bytes.subarray(start, last + 1);
    return reply
      .writeHead(206, {
        'content-length': slice.length,
        'content-range':
          rangeHeaders.get(path) ?? `bytes ${start}-${last}/${bytes.length}`,
      })
      .end(slice);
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
    files,
    uploads,
    requests,
    expiredTokens,
    rangeHeaders,
    controls,
    uri: `http://127.0.0.1:${server.address().port}`,
  };
}

export {
  catalogRoute,
  credentials,
  etag,
  fullPart,
  id,
  requestBytes,
  response,
  schema,
  storage,
  vendor,
  xml,
};
