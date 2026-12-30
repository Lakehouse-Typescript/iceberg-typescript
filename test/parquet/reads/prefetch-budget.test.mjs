import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  decodeParquetFileRows,
  encodeParquet,
} from '../../../dist/entrypoints/parquet.js';
import { IcebergTable } from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import {
  openPrefetchedParquetPages,
} from '../../../dist/parquet/read/file/ranges.js';
import { createReadAheadBufferBudget }
  from '../../../dist/io/read/ahead-budget.js';
import {
  fixtureEncryption, fixtureMasterKeyId,
} from '../../encryption/encryption-fixture.mjs';

test('prefetched ranges hold their allowance until closed', async () => {
  const budget = createReadAheadBufferBudget(8);
  const ranges = [{ start: 0, end: 8 }];
  const source = Buffer.alloc(64, 7);
  const started = Promise.withResolvers();
  const unblock = Promise.withResolvers();
  let reads = 0;
  const file = {
    size: source.length,
    async read(offset, length) {
      if (++reads === 1) {
        started.resolve();
        await unblock.promise;
      }
      return source.subarray(offset, offset + length);
    },
  };
  const noHeadroom = await openPrefetchedParquetPages(
    file, ranges, undefined, budget, true,
  );
  assert.equal(noHeadroom.file, file);
  assert.equal(reads, 0);
  const first = openPrefetchedParquetPages(file, ranges, undefined, budget);
  await started.promise;
  try {
    const declined = await openPrefetchedParquetPages(
      file, ranges, undefined, budget,
    );
    assert.equal(declined.file, file);
    assert.equal(reads, 1);
  } finally {
    unblock.resolve();
  }
  const opened = await first;
  try {
    const declined = await openPrefetchedParquetPages(
      file, ranges, undefined, budget,
    );
    assert.equal(declined.file, file);
    assert.equal(reads, 1);
    source.fill(9);
    const bytes = await opened.file.read(0, 8);
    assert.deepEqual(bytes, Buffer.alloc(8, 7));
    bytes.fill(3);
    assert.deepEqual(await opened.file.read(0, 8), Buffer.alloc(8, 7));
  } finally {
    opened.close();
    opened.close();
  }

  const next = await openPrefetchedParquetPages(
    file, ranges, undefined, budget,
  );
  assert.equal(reads, 2);
  assert.deepEqual(await next.file.read(0, 8), Buffer.alloc(8, 9));
  next.close();
});

test('aborted prefetch releases capacity when requests settle', async () => {
  const budget = createReadAheadBufferBudget(8);
  const ranges = [{ start: 0, end: 8 }];
  const controller = new AbortController();
  const started = Promise.withResolvers();
  const unblock = Promise.withResolvers();
  let reads = 0;
  const file = {
    size: 8,
    async read() {
      if (++reads === 1) {
        started.resolve();
        await unblock.promise;
      }
      return Buffer.alloc(8);
    },
  };
  const pending = openPrefetchedParquetPages(
    file, ranges, controller.signal, budget,
  );
  const cancelled = new Error('cancelled prefetch');
  const rejected = assert.rejects(pending, (error) => error === cancelled);
  await started.promise;
  controller.abort(cancelled);
  assert.equal((await openPrefetchedParquetPages(
    file, ranges, undefined, budget,
  )).file, file);
  unblock.resolve();
  await rejected;
  const next = await openPrefetchedParquetPages(
    file, ranges, undefined, budget,
  );
  assert.equal(reads, 2);
  next.close();
});

test('limited Parquet scans reuse coalesced ranges when they fit', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'text', type: 'string', required: true },
    ],
  };
  const rows = Array.from({ length: 1024 }, (_, id) => ({
    id, text: 'x'.repeat(64) + id,
  }));
  const bytes = Buffer.from(encodeParquet(schema, rows, {
    'write.parquet.page-row-limit': '64',
    'write.parquet.compression-codec': 'uncompressed',
    'write.parquet.encoding.column.id': 'plain',
    'write.parquet.encoding.column.text': 'plain',
  }));
  async function scan(readLimits) {
    const reads = [];
    const file = {
      size: bytes.length,
      async read(offset, length) {
        reads.push([offset, length]);
        return bytes.subarray(offset, offset + length);
      },
    };
    const output = await decodeParquetFileRows(file, schema, {
      limit: 100, ...(readLimits && { readLimits }),
    });
    assert.deepEqual(output, rows.slice(0, 100));
    return reads
      .map(([offset, length]) =>
        offset === 0 && length > 4 ? [4, length - 4] : [offset, length],
      )
      .filter(([offset]) => offset >= 4 && offset < bytes.length / 2);
  }
  const ranges = await scan();
  assert.equal(ranges.length, 1);
  const [, length] = ranges[0];
  assert.deepEqual(await scan({ readAheadBufferBytes: length }), ranges);
  const direct = await scan({ readAheadBufferBytes: length - 1 });
  assert.equal(direct.length, 2);
  assert.ok(direct.reduce((sum, [, size]) => sum + size, 0) < length);
});

for (const encrypted of [false, true]) {
  const type = encrypted ? 'encrypted' : 'plain';
  test(`shares a read-ahead buffer allowance across ${type} Parquet files`,
    { timeout: 10_000 }, async (t) => {
      const directory = await mkdtemp(join(tmpdir(), 'iceberg-prefetch-test-'));
      t.after(() => rm(directory, { recursive: true, force: true }));
      const schema = {
        type: 'struct',
        'schema-id': 0,
        fields: [
          { id: 1, name: 'id', type: 'int', required: true },
          { id: 2, name: 'score', type: 'int', required: true },
          { id: 3, name: 'text', type: 'string', required: true },
        ],
      };
      const rows = Array.from({ length: 1024 }, (_, id) => ({
        id, score: id ^ 123, text: 'x'.repeat(512) + id,
      }));
      const encryption = encrypted ? fixtureEncryption : undefined;
      let table = await LocalTable.create(directory, schema, {
        formatVersion: 3,
        properties: {
          'write.parquet.page-row-limit': '64',
          'write.parquet.compression-codec': 'uncompressed',
          'write.parquet.encoding.column.id': 'plain',
          'write.parquet.encoding.column.score': 'plain',
          'write.parquet.encoding.column.text': 'plain',
          'write.parquet.stats-enabled.column.id': 'false',
          ...(encrypted && { 'encryption.key-id': fixtureMasterKeyId }),
        },
      });
      table = await table.append(rows, { encryption });
      table = await table.append(rows, { encryption });
      const tasks = await table.planFiles({ encryption });
      const paths = new Set(tasks.map(({ file }) => file.path));
      const largeReads = new Map();
      const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
        ...localFileIO,
        async readRange(path, offset, length, expectedSize, signal) {
          if (paths.has(path) && length > 65_536 && !largeReads.has(path)) {
            largeReads.set(path, length);
          }
          return localFileIO.readRange(
            path, offset, length, expectedSize, signal,
          );
        },
      });
      const options = {
        encryption,
        fileConcurrency: 2,
        columns: ['score', 'text'],
        where: {
          op: 'in', column: 'id',
          values: rows.slice(0, 100).map(({ id }) => id),
        },
      };
      const expected = await Array.fromAsync(opened.scan(options, tasks));
      assert.equal(expected.length, 200);
      assert.equal(paths.size, 2);
      assert.equal(largeReads.size, paths.size);
      const bundleBytes = Math.max(...largeReads.values());
      assert.deepEqual(await Array.fromAsync(opened.scan({
        ...options, readLimits: { readAheadBufferBytes: 4 * bundleBytes },
      }, tasks)), expected);
      largeReads.clear();
      const scan = opened.scan({
        ...options, readLimits: { readAheadBufferBytes: 32_768 },
      }, tasks);
      const iterator = scan[Symbol.asyncIterator]();
      try {
        const first = await iterator.next();
        assert.equal(first.done, false);
        assert.deepEqual([...largeReads.keys()], [tasks[0].file.path]);
        const rest = await Array.fromAsync(iterator);
        assert.deepEqual([first.value, ...rest], expected);
        assert.deepEqual([...largeReads.keys()], [...paths]);
      } finally {
        await iterator.return();
      }
    });
}
