import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { localFileIO, openRangeSource } from 'iceberg-typescript/storage';

test('public source reads exact ranges from a local file', async () => {
  const path = fileURLToPath(import.meta.url);
  const source = await openRangeSource(localFileIO, path);
  assert.equal((await source.readRange(0, 6)).toString(), 'import');
  assert.equal((await source.readRange(source.size, 0)).length, 0);
});

test('binds once and forwards exact offsets, size and signals', async () => {
  const scope = new AbortController();
  let calls = 0;
  const size = BigInt(Number.MAX_SAFE_INTEGER);
  const io = {
    async size(path) {
      assert.equal(this, io);
      assert.equal(path, 'large');
      calls++;
      return size;
    },
    async readRange(path, offset, length, expected, signal) {
      assert.equal(this, io);
      assert.deepEqual([path, offset, length, expected],
        ['large', size - 1n, 1, size]);
      assert.ok(signal instanceof AbortSignal);
      return Uint8Array.of(42);
    },
  };
  const source = await openRangeSource(io, 'large', { signal: scope.signal });
  assert.equal((await source.readRange(source.size - 1, 1))[0], 42);
  const reason = new Error('stop');
  await assert.rejects(source.readRange(0, 1, AbortSignal.abort(reason)),
    error => error === reason);
  scope.abort(reason);
  await assert.rejects(source.readRange(0, 0), error => error === reason);
  assert.equal(calls, 1);
});

test('checks lengths, capability, bounds and short reads', async () => {
  const invalid = { icebergCode: 'INVALID_ARGUMENT' };
  let calls = 0;
  const io = { async readRange() { calls++; return new Uint8Array(); } };
  await assert.rejects(openRangeSource({}, 'file'), invalid);
  await assert.rejects(openRangeSource(io, 'file'), invalid);
  for (const size of [-1n, 2n ** 53n]) {
    await assert.rejects(openRangeSource(io, 'file', { size }), invalid);
  }
  const source = await openRangeSource(io, 'file', { size: 4n });
  for (const [offset, length] of [[-1, 0], [0, 0.5], [3, 2], [5, 0]]) {
    await assert.rejects(source.readRange(offset, length), invalid);
  }
  assert.equal(calls, 0);
  await assert.rejects(source.readRange(0, 1),
    { icebergCode: 'INVALID_RESPONSE' });
  assert.equal(calls, 1);
});

test('a cancelled request keeps its reason through I/O failure', async () => {
  const reason = new Error('stop');
  const controller = new AbortController();
  const signal = controller.signal;
  const io = {
    async readRange() {
      controller.abort(reason);
      throw new Error('transport stopped');
    },
  };
  const file = await openRangeSource(io, 'data', { size: 2n });
  await assert.rejects(file.readRange(0, 1, signal),
    error => error === reason);
});

test('an active range reader preserves the underlying file error', async () => {
  const reason = new Error('read failed');
  const file = await openRangeSource({
    async readRange() { throw reason; },
  }, 'data', { size: 2n });
  await assert.rejects(file.readRange(0, 1), error => error === reason);
});
