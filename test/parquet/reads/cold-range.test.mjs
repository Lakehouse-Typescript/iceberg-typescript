import assert from 'node:assert/strict';
import { test } from 'node:test';
import { encodeParquet } from '../../../dist/entrypoints/parquet.js';
import { checkedRangeReader } from '../../../dist/io/files/file-io.js';
import { readRows } from '../../../dist/io/read/data-file.js';
import { prefetchParquetOpening }
  from '../../../dist/parquet/read/file/opening-range.js';

test('checked Parquet ranges start before the cold reader loads', {
  skip: Boolean(process.versions.bun || process.versions.deno),
  timeout: 10_000,
}, async (t) => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const loaded = Promise.withResolvers();
  const reader = new URL(
    '../../../dist/parquet/read/plaintext.js', import.meta.url,
  );
  let readerLoaded = false;
  const { registerHooks } = await import('node:module');
  const hooks = registerHooks({
    load(url, context, next) {
      const result = next(url, context);
      if (url === reader.href) {
        readerLoaded = true;
        loaded.resolve();
      }
      return result;
    },
  });
  t.after(() => hooks.deregister());

  async function scan(rowCount, full) {
    const rows = Array.from({ length: rowCount }, (_, id) => ({ id }));
    const bytes = Buffer.from(encodeParquet(schema, rows, {
      'write.parquet.compression-codec': 'uncompressed',
      'write.parquet.encoding.column.id': 'plain',
    }));
    assert.equal(bytes.length <= 16 * 1024, full);
    const first = full ? [0n, bytes.length]
      : [BigInt(bytes.length - 4096), 4096];
    const calls = [];
    const file = {
      content: 0, path: 'https://store.example/data.parquet', format: 'PARQUET',
      partition: {}, recordCount: BigInt(rowCount),
      fileSize: BigInt(bytes.length),
    };
    const io = {
      read() { assert.fail('the scan requested the entire object'); },
      readRange: checkedRangeReader(async (_path, start, length, size) => {
        assert.equal(size, file.fileSize);
        calls.push([start, length]);
        if (calls.length === 1) {
          assert.equal(readerLoaded, false);
          assert.deepEqual(calls[0], first);
          await loaded.promise;
        }
        return bytes.subarray(Number(start), Number(start) + length);
      }),
    };
    assert.deepEqual(await Array.fromAsync(readRows(io, file, schema)), rows);
    assert.equal(calls.filter(([offset]) => offset === first[0]).length, 1);
  }
  await Promise.all([scan(12, true), scan(6400, false)]);
});

test('closing a prefetched Parquet opening cancels its pending range', async () => {
  let readSignal;
  const opening = prefetchParquetOpening({
    size: 20,
    read(offset, length, signal) {
      assert.deepEqual([offset, length], [8, 12]);
      readSignal = signal;
      return new Promise((_, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), {
          once: true,
        });
      });
    },
  }, 12);
  const response = assert.rejects(
    opening.file.read(8, 12), (error) => error === readSignal.reason,
  );
  await opening.close();
  assert.equal(readSignal.aborted, true);
  await response;
});
