import assert from 'node:assert/strict';
import { setTimeout as wait } from 'node:timers/promises';

const mode = process.argv[2];
assert.ok(mode === 'run' || mode === 'cleanup', 'Choose run or cleanup');
const {
  HOSTED_WORKER_URL: base,
  HOSTED_WORKER_TOKEN: token,
  HOSTED_WORKER_RUN: run,
} = process.env;
assert.match(run ?? '', /^[a-f0-9]{32}$/);
assert.ok(token && token.length >= 32, 'A sandbox token is required');
const url = new URL(base);
assert.equal(url.protocol, 'https:');
assert.match(url.hostname, /^[a-z0-9-]+\.[a-z0-9-]+\.workers\.dev$/);
assert.equal(url.hostname.split('.')[0], 'iceberg-interop-' + run);
url.pathname = '/' + mode;

let response;
const deadline = Date.now() + 120_000;
for (let attempt = 0; attempt < 12 && Date.now() < deadline; attempt++) {
  try {
    response = await fetch(url, {
      method: 'POST',
      headers: { authorization: 'Bearer ' + token, 'x-interop-run': run },
      redirect: 'error',
      signal: AbortSignal.timeout(Math.min(30_000, deadline - Date.now())),
    });
    if (![404, 502, 503, 504].includes(response.status)) {break;}
    await response.body?.cancel();
  } catch (error) {
    if (attempt === 11 || Date.now() >= deadline) {throw error;}
  }
  await wait(Math.max(0, Math.min(5_000, deadline - Date.now())));
}
assert.ok(response?.ok, `Worker ${mode} returned HTTP ${response?.status}`);
const result = await response.json();
if (mode === 'run') {
  assert.deepEqual(result, {
    count: 1, id: '9007199254740993', name: '雪', range: [2, 3],
  });
} else {
  assert.ok(Number.isSafeInteger(result.deleted) && result.deleted >= 0);
}
console.log(`Hosted Worker ${mode} passed`);
