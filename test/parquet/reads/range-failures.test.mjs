import assert from 'node:assert/strict';
import { open } from 'node:fs/promises';
import { test } from 'node:test';
import { parquetMetadata } from '../parquet-fixtures.mjs';
import {
  decodeParquetFile,
  encodeParquet,
} from '../../../dist/entrypoints/parquet.js';
import { IcebergTable } from '../../../dist/index.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import {
  openEncryptedRange, sealFile,
} from '../../../dist/encryption/index.js';
import {
  checkedRangeReader, openRangeFile, scanRangeOpeners,
} from '../../../dist/io/files/file-io.js';
import { openModularParquet } from '../../../dist/parquet/encryption.js';
import { fixtureEncryption } from '../../encryption/encryption-fixture.mjs';
import {
  createTable,
  rows,
  schema,
} from '../range-failures-fixture.mjs';

function stall(signal, entered) {
  signal?.throwIfAborted();
  return new Promise((_, reject) => {
    signal?.addEventListener(
      'abort',
      () => reject(new Error('stalled range was cancelled')),
      { once: true },
    );
    entered.resolve();
  });
}

test(
  'local Parquet scans close their ranges on completion, return, abort, and decode failure',
  async (t) => {
    const { table, file } = await createTable(t);
    const openRange = scanRangeOpeners.get(localFileIO);
    const active = new Set();
    let opened = 0;
    scanRangeOpeners.set(localFileIO, async (...args) => {
      const range = await openRange(...args);
      active.add(range);
      opened++;
      return {
        ...range,
        async close() {
          await range.close();
          assert.ok(active.delete(range));
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, openRange));

    const scan = (signal) =>
      table.scanColumns({
        columns: ['score'],
        batchSize: 4,
        fileConcurrency: 2,
        rowGroupConcurrency: 2,
        signal,
      });
    const firstBatch = { rowCount: 4, columns: { score: [10, 11, 12, 13] } };
    const all = await Array.fromAsync(scan());
    assert.deepEqual(
      all.flatMap((batch) => batch.columns.score),
      rows.map((row) => row.score),
    );
    assert.equal(opened, 1);
    assert.equal(active.size, 0);

    const early = scan();
    assert.deepEqual((await early.next()).value, firstBatch);
    assert.equal(active.size, 1);
    await early.return();
    assert.equal(active.size, 0);

    const controller = new AbortController();
    const aborted = scan(controller.signal);
    assert.deepEqual((await aborted.next()).value, firstBatch);
    controller.abort(new Error('scan stopped'));
    await assert.rejects(aborted.next(), /scan stopped/);
    assert.equal(active.size, 0);

    const handle = await open(new URL(file.path), 'r+');
    try {
      await handle.write(Buffer.from('BAD!'), 0, 4, 0);
    } finally {
      await handle.close();
    }
    await assert.rejects(scan().next(), /Invalid Parquet file header/);
    assert.equal(opened, 4);
    assert.equal(active.size, 0);
  },
);

test('closing a limited Parquet range scan cancels prefetched reads',
  { timeout: 10_000 },
  async () => {
    const shape = {
      ...schema,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const source = Array.from({ length: 64_000 }, (_, id) => ({ id }));
    const bytes = Buffer.from(encodeParquet(shape, source, {
      'write.parquet.page-row-limit': '2000',
      'write.parquet.row-group-size-bytes': '65536',
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    }));
    const groups = parquetMetadata(bytes).row_groups;
    assert.ok(groups.length >= 3);
    const second = Number(groups[1].columns[0].meta_data.data_page_offset);
    const entered = Promise.withResolvers();
    const signalSeen = Promise.withResolvers();
    const file = {
      size: bytes.length,
      async read(offset, length, signal) {
        if (offset === second) {
          try {
            await stall(signal, entered);
          } finally {
            signalSeen.resolve(signal.aborted);
          }
        }
        return bytes.subarray(offset, offset + length);
      },
    };
    const rows = decodeParquetFile(file, shape, { limit: source.length });
    try {
      const next = rows.next();
      await entered.promise;
      assert.deepEqual(await next, { done: false, value: { id: 0 } });
    } finally {
      await rows.return();
    }
    assert.equal(await signalSeen.promise, true);
  },
);

test('limited Parquet scans check the marker with the first column or fall back', async () => {
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const source = Array.from({ length: 6400 }, (_, id) => ({ id }));
  const bytes = Buffer.from(encodeParquet(shape, source, {
    'write.parquet.compression-codec': 'uncompressed',
    'write.parquet.encoding.column.id': 'plain',
  }));
  assert.ok(bytes.length > 16 * 1024);
  for (const rejectsUnion of [false, true]) {
    const calls = [];
    const file = {
      size: bytes.length,
      async read(offset, length) {
        calls.push({ offset, length });
        if (rejectsUnion && offset === 0 && length > 4) {
          throw new Error('adapter requires an exact data range');
        }
        return Buffer.from(bytes.subarray(offset, offset + length));
      },
    };
    assert.deepEqual(
      await Array.fromAsync(decodeParquetFile(file, shape, { limit: 1 })),
      source.slice(0, 1),
    );
    const first = calls.find(({ offset }) => offset === 0);
    assert.ok(first.length > 4);
    assert.equal(calls.some(({ offset, length }) =>
      offset === 0 && length === 4), rejectsUnion);
    assert.equal(calls.some(({ offset }) => offset === 4), rejectsUnion);
  }
});

test('checked Parquet table scans read the marker with the first column', async (t) => {
  const { table, file } = await createTable(t);
  const data = await localFileIO.read(file.path);
  const [group] = parquetMetadata(data).row_groups;
  const first = group.columns[0].meta_data;
  assert.equal(first.data_page_offset, 4n);
  const calls = [];
  let corrupt = false;
  const readRange = checkedRangeReader(
    async (path, offset, length, size, signal) => {
      const bytes = await localFileIO.readRange(
        path, offset, length, size, signal,
      );
      if (path === file.path) {
        calls.push([offset, length]);
        if (corrupt && offset === 0n) {
          bytes.write('BAD!');
        }
      }
      return bytes;
    },
  );
  const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
    read: localFileIO.read,
    readRange,
  });
  const scan = () => opened.scan({ columns: ['id', 'score'] });
  assert.deepEqual(
    await Array.fromAsync(scan()), rows.map(({ id, score }) => ({ id, score })),
  );
  assert.deepEqual(calls.filter(([offset]) => offset < 5n), [
    [0n, Number(first.total_compressed_size) + 4],
  ]);
  calls.length = 0;
  assert.deepEqual(
    await Array.fromAsync(opened.scan({ columns: ['score'] })),
    rows.map(({ score }) => ({ score })),
  );
  assert.deepEqual(calls.filter(([offset]) => offset < 5n), [[0n, 4]]);
  corrupt = true;
  await assert.rejects(scan().next(), /Invalid Parquet file header/);
});

test('a corrupt fused marker aborts a later standalone Parquet range', {
  timeout: 10_000,
}, async () => {
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const source = Array.from({ length: 64_000 }, (_, id) => ({ id }));
  const bytes = Buffer.from(encodeParquet(shape, source, {
    'write.parquet.row-group-size-bytes': '65536',
    'write.parquet.compression-codec': 'uncompressed',
    'write.parquet.encoding.column.id': 'plain',
  }));
  const groups = parquetMetadata(bytes).row_groups;
  assert.ok(groups.length >= 2);
  const second = Number(groups[1].columns[0].meta_data.data_page_offset);
  const entered = Promise.withResolvers();
  const cancelled = Promise.withResolvers();
  const file = {
    size: bytes.length,
    async read(offset, length, signal) {
      if (offset === second) {
        try {
          await stall(signal, entered);
        } finally {
          cancelled.resolve(signal.aborted);
        }
      }
      if (offset === 0) {
        await entered.promise;
        const data = Buffer.from(bytes.subarray(0, length));
        data.write('BAD!');
        return data;
      }
      return bytes.subarray(offset, offset + length);
    },
  };
  const scan = decodeParquetFile(file, shape, { limit: source.length });
  await assert.rejects(scan.next(), /Invalid Parquet file header/);
  assert.equal(await cancelled.promise, true);
});

test(
  'an invalid Parquet header cancels the pending footer probe',
  { timeout: 10000 },
  async (t) => {
    const { table, file } = await createTable(t);
    const entered = Promise.withResolvers();
    const footer = file.fileSize - 4096n;
    assert.ok(footer > 4n);
    let cancelled = false;
    let failFooter = false;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      async readRange(path, offset, length, expectedSize, signal) {
        if (path === file.path && offset === footer) {
          if (failFooter) {
            throw new Error('footer read failed');
          }
          try {
            return await stall(signal, entered);
          } finally {
            cancelled = signal?.aborted;
          }
        }
        if (path === file.path && offset === 0n && length === 4) {
          await entered.promise;
          return Buffer.from('BAD!');
        }
        return localFileIO.readRange(
          path,
          offset,
          length,
          expectedSize,
          signal,
        );
      },
    });
    await assert.rejects(opened.scan().next(), /Invalid Parquet file header/);
    assert.equal(cancelled, true);
    failFooter = true;
    await assert.rejects(opened.scan().next(), /Invalid Parquet file header/);
  },
);

for (const [format, encryption, expectedError] of [
  ['plain', undefined, /Parquet page checksum mismatch/],
  ['encrypted', fixtureEncryption, /AES-GCM authentication failed/],
]) {
  test(
    `a damaged ${format} Parquet column cancels a stalled sibling range`,
    { timeout: 10000 },
    async (t) => {
      const { table, file } = await createTable(t, encryption);
      const source = await openRangeFile(localFileIO, file.path, file.fileSize);
      const metadata = encryption
        ? (await openModularParquet(source, file.keyMetadata, file.path))
            .metadata
        : parquetMetadata(await localFileIO.read(file.path));
      assert.equal(metadata.row_groups.length, 1);
      const [first, , second] = metadata.row_groups[0].columns.map(
        (chunk) => chunk.meta_data.data_page_offset,
      );
      assert.ok(second - first > 8192n && second < file.fileSize - 4096n);
      const [damagedRange, stalledRange] = encryption
        ? [first, second]
        : [second, first];
      const entered = Promise.withResolvers();
      let damage = true;
      let cancelled = false;
      const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
        ...localFileIO,
        async readRange(path, offset, length, expectedSize, signal) {
          if (damage && path === file.path && offset === stalledRange) {
            try {
              return await stall(signal, entered);
            } finally {
              cancelled = signal?.aborted;
            }
          }
          if (damage && path === file.path && offset === damagedRange) {
            await entered.promise;
            const bytes = Buffer.from(
              await localFileIO.readRange(
                path,
                offset,
                length,
                expectedSize,
                signal,
              ),
            );
            const corrupted = encryption
              ? 4 + bytes.readUInt32LE(0) - 1
              : bytes.length - 1;
            bytes[corrupted] ^= 1;
            return bytes;
          }
          return localFileIO.readRange(
            path,
            offset,
            length,
            expectedSize,
            signal,
          );
        },
      });
      const caller = new AbortController();
      const options = {
        columns: ['id', 'score'],
        encryption,
        fileConcurrency: 2,
        rowGroupConcurrency: 2,
        signal: caller.signal,
      };
      await assert.rejects(opened.scan(options).next(), expectedError);
      assert.equal(cancelled, true);
      assert.equal(caller.signal.aborted, false);
      damage = false;
      assert.deepEqual(
        await Array.fromAsync(opened.scan(options)),
        rows.map(({ id, score }) => ({ id, score })),
      );
    },
  );
}

test(
  'an aborted AES-GCM stream read leaves a second scope free to read and cache the same block',
  { timeout: 10000 },
  async () => {
    const plaintext = Buffer.from(
      'encrypted ranges belong to separate callers',
    );
    const { bytes, keyMetadata } = sealFile(plaintext, { keyLength: 16 });
    const entered = Promise.withResolvers();
    let blockReads = 0;
    const io = {
      async read() {
        assert.fail('Unexpected full-file read');
      },
      async size() {
        return BigInt(bytes.length);
      },
      async readRange(_path, offset, length, _expectedSize, signal) {
        if (offset === 8n && ++blockReads === 1) {
          return stall(signal, entered);
        }
        return bytes.subarray(Number(offset), Number(offset) + length);
      },
    };
    const range = await openEncryptedRange(
      io,
      'file:///stream-test',
      keyMetadata,
      BigInt(bytes.length),
    );
    const first = new AbortController();
    const other = new AbortController();
    const rejected = assert.rejects(
      range.read(0, 10, first.signal),
      /cancelled/,
    );
    await entered.promise;
    assert.deepEqual(
      await range.read(2, 17, other.signal),
      plaintext.subarray(2, 19),
    );
    first.abort();
    await rejected;
    assert.deepEqual(await range.read(0, plaintext.length), plaintext);
    assert.equal(blockReads, 2);
  },
);
