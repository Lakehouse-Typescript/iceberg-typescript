import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createR2BindingFileIO } from '../../dist/index.js';

const path = 's3://bucket/root/data.bin';
const bytes = Uint8Array.from([0, 1, 2, 3, 4, 5]);

function object(contents, options = {}) {
  return {
    size: options.size ?? contents.byteLength,
    ...(options.range && { range: options.range }),
    async arrayBuffer() {
      return contents.slice().buffer;
    },
  };
}

function bucket(overrides = {}) {
  const files = new Map([['data.bin', bytes]]);
  const calls = [];
  return {
    calls,
    files,
    head: async (key) => {
      calls.push(['head', key]);
      const contents = files.get(key);
      return contents ? { size: contents.byteLength } : null;
    },
    get: async (key, options) => {
      calls.push(['get', key, options]);
      const contents = files.get(key);
      if (!contents) {
        return null;
      }
      if (!options?.range) {
        return object(contents);
      }
      const { offset, length } = options.range;
      return object(contents.slice(offset, offset + length), {
        size: contents.byteLength,
        range: { offset, length },
      });
    },
    put: async (key, value, options) => {
      calls.push(['put', key, value, options]);
      if (files.has(key)) {
        return null;
      }
      files.set(key, new Uint8Array(value));
      return { size: value.byteLength };
    },
    delete: async (key) => {
      calls.push(['delete', key]);
      files.delete(key);
    },
    ...overrides,
  };
}

test('validates R2 mount prefixes and rejects paths outside the mount',
  async () => {
  for (const prefix of [
    's3://bucket/root',
    's3://bucket/root?query/',
    's3://bucket/root/#fragment/',
    'https://bucket/root/',
    's3://bucket/root/with\nnewline/',
  ]) {
    assert.throws(() => createR2BindingFileIO(bucket(), prefix), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  const io = createR2BindingFileIO(bucket(), 's3://bucket/root/');
  for (const location of [
    's3://bucket/other/data.bin',
    's3://bucket/root/',
    's3://bucket/root/name?query',
    's3://bucket/root/name#fragment',
  ]) {
    await assert.rejects(io.size(location), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  },
);

test('reads, sizes, writes, and deletes files under the R2 mount', async () => {
  const store = bucket();
  const io = createR2BindingFileIO(store, 's3://bucket/root/');
  assert.deepEqual(await io.read(path), bytes);
  assert.equal(await io.size(path), 6n);
  const view = bytes.subarray(1, 4);
  await io.write('s3://bucket/root/new.bin', view);
  assert.deepEqual(store.files.get('new.bin'), Uint8Array.from([1, 2, 3]));
  const put = store.calls.find(([name]) => name === 'put');
  assert.equal(put[3].onlyIf.get('if-none-match'), '*');
  await assert.rejects(io.write(path, bytes), {
    icebergCode: 'FILE_ALREADY_EXISTS',
  });
  await io.delete('s3://bucket/root/new.bin');
  assert.equal(store.files.has('new.bin'), false);
  assert.deepEqual(
    store.calls.filter(([name]) => name === 'delete'),
    [['delete', 'new.bin']],
  );
});

test('validates missing objects, lengths, and aborts during object reads', async () => {
  const missing = createR2BindingFileIO(bucket({
    get: async () => null,
    head: async () => null,
  }), 's3://bucket/root/');
  await assert.rejects(missing.read(path), { icebergCode: 'FILE_NOT_FOUND' });
  await assert.rejects(missing.size(path), { icebergCode: 'FILE_NOT_FOUND' });

  const invalidSize = createR2BindingFileIO(bucket({
    head: async () => ({ size: Number.MAX_SAFE_INTEGER + 1 }),
  }), 's3://bucket/root/');
  await assert.rejects(invalidSize.size(path), {
    icebergCode: 'INVALID_RESPONSE',
  });

  const shortRead = createR2BindingFileIO(bucket({
    get: async () => object(Uint8Array.of(1), { size: 2 }),
  }), 's3://bucket/root/');
  await assert.rejects(shortRead.read(path), {
    icebergCode: 'INVALID_RESPONSE',
  });

  const controller = new AbortController();
  const pending = Promise.withResolvers();
  const aborting = createR2BindingFileIO(bucket({
    get: () => pending.promise,
  }), 's3://bucket/root/');
  const read = aborting.read(path, controller.signal);
  controller.abort();
  pending.resolve(object(bytes));
  await assert.rejects(read, { name: 'AbortError' });
});

test('reads checked byte ranges and validates range responses', async () => {
  const store = bucket();
  const io = createR2BindingFileIO(store, 's3://bucket/root/');
  assert.deepEqual(await io.readRange(path, 2n, 3), Uint8Array.of(2, 3, 4));
  assert.deepEqual(await io.readRange(path, 2n, 3, 6n), Uint8Array.of(2, 3, 4));
  const reads = store.calls.filter(([name]) => name === 'get');
  assert.deepEqual(reads.at(-1)[2], { range: { offset: 2, length: 3 } });
  const callCount = reads.length;
  assert.deepEqual(await io.readRange(path, 2n, 0), new Uint8Array(0));
  const readCount = store.calls.filter(([name]) => name === 'get').length;
  assert.equal(readCount, callCount);

  const badSize = createR2BindingFileIO(bucket({
    get: async (_key, options) => object(bytes.subarray(0, 3), {
      range: options.range,
      size: 5,
    }),
  }), 's3://bucket/root/');
  await assert.rejects(badSize.readRange(path, 0n, 3, 6n), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badRange = createR2BindingFileIO(bucket({
    get: async (_key, options) => object(bytes.subarray(0, 3), {
      range: { ...options.range, offset: 1 },
    }),
  }), 's3://bucket/root/');
  await assert.rejects(badRange.readRange(path, 0n, 3), {
    icebergCode: 'INVALID_RESPONSE',
  });

  const shortRange = createR2BindingFileIO(bucket({
    get: async (_key, options) => object(bytes.subarray(0, 2), {
      range: options.range,
    }),
  }), 's3://bucket/root/');
  await assert.rejects(shortRange.readRange(path, 0n, 3), {
    icebergCode: 'INVALID_RESPONSE',
  });

  const missing = createR2BindingFileIO(bucket({ get: async () => null }),
    's3://bucket/root/');
  await assert.rejects(missing.readRange(path, 0n, 1), {
    icebergCode: 'FILE_NOT_FOUND',
  });
});
