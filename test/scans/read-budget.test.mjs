import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setImmediate as nextTick } from 'node:timers/promises';
import { readWholeFile, withReadSignal } from '../../dist/io/files/file-io.js';
import { withReadBudget } from '../../dist/io/read/budget.js';
import { readManifestBatches } from '../../dist/manifests/read-batches.js';

test('shares read reservations across signals and releases errors', async (
) => {
  const opened = [];
  const held = new Map(
    ['first', 'second', 'third'].map((path) => [path, Promise.withResolvers()]),
  );
  const raw = {
    read(path) {
      opened.push(path);
      return held.get(path).promise;
    },
    readRange(path) {
      return this.read(path);
    },
  };
  const io = withReadBudget(raw, 10);
  const signal = new AbortController().signal;
  const scoped = withReadSignal(io, signal);
  assert.equal(withReadBudget(scoped, 10), scoped);

  const first = readWholeFile(scoped, 'first', 6n);
  const second = io.readRange('second', 0n, 4);
  const failure = new Error('read failed');
  const failed = assert.rejects(second, (error) => error === failure);
  const third = scoped.readRange('third', 0n, 5);
  await nextTick();
  assert.deepEqual(opened, ['first', 'second']);

  held.get('second').reject(failure);
  await failed;
  await nextTick();
  assert.deepEqual(opened, ['first', 'second']);

  held.get('first').resolve(Buffer.alloc(6));
  assert.equal((await first).length, 6);
  held.get('third').resolve(Buffer.alloc(5));
  assert.equal((await third).length, 5);
  assert.deepEqual(opened, ['first', 'second', 'third']);
});

test('cancels queued requests before calling storage', async () => {
  const controller = new AbortController();
  const held = Promise.withResolvers();
  const opened = [];
  const io = withReadBudget(withReadSignal({
    async read() {
      assert.fail('expected a range');
    },
    readRange(path) {
      opened.push(path);
      return held.promise;
    },
  }, controller.signal), 10);

  const reason = new Error('cancelled scan');
  const first = assert.rejects(
    io.readRange('first', 0n, 10), (error) => error === reason,
  );
  await nextTick();
  const queued = assert.rejects(
    io.readRange('queued', 0n, 1), (error) => error === reason,
  );
  controller.abort(reason);
  await queued;
  assert.deepEqual(opened, ['first']);
  held.resolve(Buffer.alloc(10));
  await first;
});

test('checks the size of whole-file reads before issuing them', async () => {
  const reads = [];
  const io = withReadBudget({
    async read(path) {
      reads.push(path);
      return Buffer.alloc(path === 'grew' ? 9 : 8);
    },
    async readRange() {
      assert.fail('unchecked ranges cannot confirm the whole file length');
    },
  }, 8);
  assert.equal((await readWholeFile(io, 'exact', 8n)).length, 8);
  await assert.rejects(readWholeFile(io, 'huge', 9n), {
    name: 'IcebergReadLimitError',
    icebergCode: 'DATA_SIZE_LIMIT',
    resource: 'In-flight storage read size',
    limitName: 'inFlightReadBytes',
    actual: 9n, limit: 8, unit: 'bytes',
  });
  await assert.rejects(readWholeFile(io, 'grew', 8n), {
    icebergCode: 'CORRUPT_DATA',
  });
  await assert.rejects(io.read('unknown'), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.deepEqual(reads, ['exact', 'grew']);
});

test('uses the scan allowance when retaining a batch of manifest reads', async (
) => {
  const requested = [];
  const io = withReadBudget({
    async read() { return Buffer.alloc(0); },
  }, 10);
  const batches = readManifestBatches(
    io,
    [1, 2].map((id) => ({
      length: 6n,
      async read() {
        requested.push(id);
        return id;
      },
    })),
  );
  assert.deepEqual(await batches.next(), { value: 1, done: false });
  assert.deepEqual(requested, [1]);
  assert.deepEqual(await batches.next(), { value: 2, done: false });
  assert.deepEqual(await batches.next(), { value: undefined, done: true });
  assert.deepEqual(requested, [1, 2]);
});
