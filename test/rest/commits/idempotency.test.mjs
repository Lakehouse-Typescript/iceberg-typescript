import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { catalogError } from '../../../dist/catalog/errors.js';
import { createIdempotencyContext } from
  '../../../dist/catalog/server/rest/transport/idempotency-config.js';
import {
  prepareIdempotency,
  runIdempotentMutation,
} from '../../../dist/catalog/server/rest/transport/idempotency.js';

const key = '01890f3e-7c00-7000-8000-000000000001';
const store = { async run(_input, execute) { return execute(); } };

function context(options = {}) {
  return {
    maxRequestBytes: 1024,
    idempotency: createIdempotencyContext('/warehouse', {
      store,
      scope: 'catalog-main',
      keyLifetime: 'PT1.25S',
      ...options,
    }),
  };
}

function mutationRequest({
  query = 'b=2&a=1&a=0',
  token = 'first',
  trace = 'one',
  body = '{"value":1}',
  mediaType = 'application/json',
} = {}) {
  return new Request('https://catalog.invalid/v1/tables/records?' + query, {
    method: 'POST',
    headers: {
      authorization: 'Bearer ' + token,
      'content-type': mediaType,
      'idempotency-key': key,
      'x-request-id': trace,
    },
    body,
  });
}

test('normalizes keyed mutation fingerprints and preserves the request body',
  async () => {
    const configured = context();
    const first = await prepareIdempotency(
      configured,
      mutationRequest(),
      'user03',
    );
    const equivalent = await prepareIdempotency(
      configured,
      mutationRequest({ query: 'a=0&b=2&a=1', token: 'rotated', trace: 'two' }),
      'user03',
    );
    const differentPrincipal = await prepareIdempotency(
      configured,
      mutationRequest(),
      'user06',
    );
    const differentHeader = await prepareIdempotency(
      configured,
      mutationRequest({ mediaType: 'application/problem+json' }),
      'user03',
    );

    assert.equal(first.idempotency.key, key);
    assert.equal(
      first.idempotency.fingerprint,
      equivalent.idempotency.fingerprint,
    );
    assert.notEqual(first.idempotency.scope, 'catalog-main');
    assert.equal(
      first.idempotency.scope,
      'catalog-main:' + createHash('sha256').update('user03').digest('hex'),
    );
    assert.notEqual(first.idempotency.fingerprint,
      differentPrincipal.idempotency.fingerprint);
    assert.notEqual(
      first.idempotency.scope,
      differentPrincipal.idempotency.scope,
    );
    assert.notEqual(first.idempotency.fingerprint,
      differentHeader.idempotency.fingerprint);
    assert.equal(await first.request.text(), '{"value":1}');
  },
);

test('skips unkeyed and read requests, validates UUIDv7 keys and body limits',
  async () => {
    const configured = context();
    const get = new Request('https://catalog.invalid/v1/config', {
      headers: { 'idempotency-key': key },
    });
    assert.deepEqual(await prepareIdempotency(configured, get, 'user03'), {
      request: get,
    });
    const noKey = new Request('https://catalog.invalid/v1/tables', {
      method: 'DELETE',
    });
    assert.deepEqual(await prepareIdempotency(configured, noKey, 'user03'), {
      request: noKey,
    });
    const noStore = { maxRequestBytes: 10 };
    const noStoreRequest = mutationRequest();
    assert.deepEqual(
      await prepareIdempotency(noStore, noStoreRequest, 'user03'),
      { request: noStoreRequest },
    );

    await assert.rejects(
      prepareIdempotency(
        configured,
        new Request('https://catalog.invalid/v1/tables', {
          method: 'POST',
          headers: { 'idempotency-key': 'not-a-uuid' },
          body: '{}',
        }),
        'user03',
      ),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      prepareIdempotency(
        { ...configured, maxRequestBytes: 2 },
        mutationRequest({ body: '{"too":"large"}' }),
        'user03',
      ),
      { icebergCode: 'DATA_SIZE_LIMIT' },
    );
  },
);

test('runs keyed mutations through the store and converts execution errors',
  async () => {
    const calls = [];
    const configured = context({
      store: {
        async run(input, execute) {
          calls.push(input);
          return await execute();
        },
      },
    });
    const prepared = await prepareIdempotency(
      configured,
      mutationRequest(),
      'user03',
    );
    const response = await runIdempotentMutation(
      configured,
      { value: 'table.create', idempotency: prepared.idempotency },
      async () => new Response('created', { status: 201 }),
    );
    assert.equal(response.status, 201);
    assert.deepEqual(calls, [{
      ...prepared.idempotency,
      lifetimeMs: 1250,
    }]);

    const failed = await runIdempotentMutation(
      configured,
      { value: 'table.create', idempotency: prepared.idempotency },
      async () => { throw catalogError('INVALID_ARGUMENT', 'invalid input'); },
    );
    assert.equal(failed.status, 400);

    let executed = false;
    const passthrough = await runIdempotentMutation(
      { ...configured, idempotency: undefined },
      { value: 'table.create' },
      async () => {
        executed = true;
        return new Response('direct');
      },
    );
    assert.equal(executed, true);
    assert.equal(await passthrough.text(), 'direct');
  },
);

test('validates idempotency store options and ISO duration syntax', () => {
  assert.equal(createIdempotencyContext('/warehouse', undefined), undefined);
  const defaults = createIdempotencyContext('/warehouse', { store });
  assert.equal(defaults.keyLifetime, 'PT30M');
  assert.equal(defaults.scope, '/warehouse');
  assert.equal(defaults.lifetimeMs, 30 * 60 * 1000);
  assert.equal(
    createIdempotencyContext('/warehouse', {
      store,
      keyLifetime: 'P2DT3H4M5.678901234S',
    }).lifetimeMs,
    183_845_678,
  );

  for (const options of [
    { scope: 'main' },
    { store: {}, scope: 'main' },
    { store, scope: ' ' },
  ]) {
    assert.throws(
      () => createIdempotencyContext('/warehouse', options),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  }
  for (const keyLifetime of [
    '', 'P', 'PT', 'P1DT', 'PT0S', 'PT0.000S', 'PT0.0001S',
    'P200000000000D',
  ]) {
    assert.throws(
      () => createIdempotencyContext('/warehouse', { store, keyLifetime }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  }
});
