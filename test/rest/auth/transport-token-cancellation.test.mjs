import assert from 'node:assert/strict';
import { test } from 'node:test';
import { IcebergError } from '../../../dist/errors.js';
import {
  RestTransport,
} from '../../../dist/catalog/rest/transport/transport.js';

test('REST timeout interrupts an unresolved token callback', async () => {
  for (const method of ['GET', 'POST']) {
    const token = new Promise(() => {});
    let fetches = 0;
    const transport = new RestTransport(
      new URL('https://catalog.invalid'),
      {
        timeoutMs: 30,
        token: () => token,
        fetch() {
          fetches++;
          return new Response('{}');
        },
      },
      undefined,
    );

    await assert.rejects(
      transport.request(method, '/v1/request'),
      (error) =>
        error instanceof IcebergError && error.icebergCode === 'TIMEOUT',
    );
    assert.equal(fetches, 0);
  }
});

test('caller cancellation interrupts token lookup and preserves its reason', async () => {
  const controller = new AbortController();
  const token = new Promise(() => {});
  const reason = new Error('caller stopped the request');
  let fetches = 0;
  const transport = new RestTransport(
    new URL('https://catalog.invalid'),
    {
      timeoutMs: 1000,
      token: () => token,
      fetch() {
        fetches++;
        return new Response('{}');
      },
    },
    undefined,
  );

  const pending = transport.request(
    'POST', '/v1/commit', {}, undefined, { signal: controller.signal },
  );
  controller.abort(reason);
  await assert.rejects(pending, (error) => error === reason);
  assert.equal(fetches, 0);
});

test('a pre-aborted REST request does not invoke token lookup', async () => {
  const controller = new AbortController();
  const reason = new Error('already stopped');
  controller.abort(reason);
  let tokenCalls = 0;
  const transport = new RestTransport(
    new URL('https://catalog.invalid'),
    {
      token() {
        tokenCalls++;
        return 'token';
      },
      fetch: async () => new Response('{}'),
    },
    undefined,
  );

  await assert.rejects(
    transport.request(
      'GET', '/v1/config', {}, undefined, { signal: controller.signal },
    ),
    (error) => error === reason,
  );
  assert.equal(tokenCalls, 0);
});
