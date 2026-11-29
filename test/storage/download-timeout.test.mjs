import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { createAzureFileIO } from '../../dist/entrypoints/azure.js';
import { createGcsFileIO } from '../../dist/entrypoints/gcs.js';
import { RestTransport } from '../../dist/catalog/rest/transport/transport.js';

test('object and REST downloads allow progress and time out on stalls', async (
  t,
) => {
  const timeoutMs = 1500;
  const server = createServer((request, response) => {
    const range = request.headers.range !== undefined;
    const body = Buffer.from('[42]');
    if (range) {
      response.writeHead(206, { 'content-range': 'bytes 0-3/4' });
    }
    response.write(body.subarray(0, 1));
    if (request.url.includes('stall')) {
      return;
    }
    let sent = 1;
    const progress = setInterval(() => {
      response.write(body.subarray(sent, sent + 1));
      if (++sent === body.length) {
        response.end();
      }
    }, 550);
    response.once('close', () => clearInterval(progress));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.closeAllConnections();
    return new Promise((resolve) => server.close(resolve));
  });

  const endpoint = 'http://127.0.0.1:' + server.address().port;
  const gcs = createGcsFileIO({ endpoint, timeoutMs });
  const account = 'account.dfs.core.windows.net';
  const azure = createAzureFileIO({
    endpoints: { [account]: endpoint }, timeoutMs,
  });
  const rest = new RestTransport(new URL(endpoint), { timeoutMs }, undefined);
  const stores = [
    [gcs, 'gs://bucket/'],
    [azure, 'abfss://container@' + account + '/'],
  ];
  await Promise.all([
    ...stores.map(async ([io, root]) => {
      const [whole, range] = await Promise.all([
        io.read(root + 'whole'),
        io.readRange(root + 'range', 0n, 4),
      ]);
      assert.equal(Buffer.from(whole).toString(), '[42]');
      assert.equal(Buffer.from(range).toString(), '[42]');
      await assert.rejects(io.read(root + 'stall'), { icebergCode: 'TIMEOUT' });
    }),
    (async () => {
      assert.deepEqual((await rest.request('GET', 'progress')).body, [42]);
      await assert.rejects(rest.request('GET', 'stall'), {
        icebergCode: 'TIMEOUT',
      });
    })(),
  ]);
});
