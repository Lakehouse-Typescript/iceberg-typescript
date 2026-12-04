import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { sendHttpRequest } from '../../dist/io/http/cloud-request.js';

test('Node HTTP requests honor explicit paths and upload bodies', async (t) => {
  let received;
  const requestReceived = new Promise((resolve) => {
    received = resolve;
  });
  const server = createServer((request, response) => {
    const chunks = [];
    request.on('data', (chunk) => chunks.push(chunk));
    request.on('end', () => {
      received({
        method: request.method,
        path: request.url,
        body: Buffer.concat(chunks),
      });
      response.end('accepted');
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.closeAllConnections();
    return new Promise((resolve) => server.close(resolve));
  });

  const response = await sendHttpRequest(
    new URL(`http://127.0.0.1:${server.address().port}/ignored`),
    {
      method: 'POST',
      path: '/selected?source=options',
      headers: { 'content-type': 'application/octet-stream' },
      bytes: Uint8Array.of(7, 8),
    },
  );
  const responseBytes = [];
  for await (const chunk of response) {
    responseBytes.push(chunk);
  }
  assert.equal(Buffer.concat(responseBytes).toString(), 'accepted');
  assert.deepEqual(await requestReceived, {
    method: 'POST',
    path: '/selected?source=options',
    body: Buffer.from([7, 8]),
  });
});
