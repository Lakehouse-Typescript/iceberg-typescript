import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setImmediate as nextTick } from 'node:timers/promises';
import {
  decodeParquetFile,
  encodeParquet,
} from 'iceberg-typescript/parquet';
import { IcebergTable } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { localFileIO } from 'iceberg-typescript/storage';
import { checkedRangeReader } from '../../../dist/io/files/file-io.js';
import { parquetMetadata } from '../parquet-fixtures.mjs';
import {
  ReadAheadBufferBudget, ReadAheadDemand,
  readAheadBufferBudget, readAheadDemand,
} from '../../../dist/io/read/ahead-budget.js';
import {
  streamParquetGroups,
} from '../../../dist/parquet/read/scan/group-stream.js';
import {
  ParquetReadAheadCapacityError, parquetGroupRetention,
} from '../../../dist/parquet/read/scan/group-retention.js';
import {
  readParquetChunks,
} from '../../../dist/parquet/read/scan/column-read.js';

function batch(index) {
  return [{ *[Symbol.iterator]() { yield { index }; } }];
}

function columns(value) {
  return new Map([['id', [{ columnName: 'id', columnData: value }]]]);
}

test('decoded read-ahead counts shared backing buffers once', () => {
  const budget = new ReadAheadBufferBudget(8);
  const backing = new ArrayBuffer(8);
  const first = parquetGroupRetention(budget, () => true);
  const second = parquetGroupRetention(budget, () => true);
  first.retain({
    packedInt32: { intValues: new Int32Array(backing, 0, 1) },
    get columnData() {
      return assert.fail('accounting materialized packed data');
    },
  });
  first.retain(columns([new Uint8Array(backing, 4, 2)]));
  second.retain(columns([new Uint8Array(backing, 6)]));
  assert.equal(budget.tryReserve(1), undefined);
  first.release();
  assert.equal(budget.tryReserve(1), undefined);
  second.release();
  const release = budget.tryReserve(8);
  assert.equal(typeof release, 'function');
  release();
});

test('speculative reads reserve input until all backing views are released',
  async () => {
    const budget = new ReadAheadBufferBudget(8);
    const input = parquetGroupRetention(budget, () => true);
    const decoded = parquetGroupRetention(budget, () => true);
    const pending = Promise.withResolvers();
    const read = input.read(8, () => pending.promise);
    try {
      await assert.rejects(
        decoded.read(1, () => assert.fail('issued a read without capacity')),
        ParquetReadAheadCapacityError,
      );
    } finally {
      pending.resolve(new ArrayBuffer(8));
    }
    decoded.retain(new Uint8Array(await read, 4));
    input.release();
    assert.equal(budget.tryReserve(1), undefined);
    decoded.release();
    const release = budget.tryReserve(8);
    assert.equal(typeof release, 'function');
    release();
  },
);

test('failed speculative reads return their reservation', async () => {
  const budget = new ReadAheadBufferBudget(8);
  const input = parquetGroupRetention(budget, () => true);
  const failure = new Error('storage failed');
  await assert.rejects(input.read(8, () => Promise.reject(failure)), failure);
  await assert.rejects(input.read(8, () => new ArrayBuffer(1)), {
    icebergCode: 'INVALID_RESPONSE',
  });
  assert.equal((await input.read(8, () => new ArrayBuffer(8))).byteLength, 8);
  input.release();
});

for (const nested of [false, true]) {
  const layout = nested ? 'nested' : 'flat';
  test(`scan stops ${layout} speculative reads before fetching another column`,
    async () => {
      const type = nested ? {
        type: 'list', 'element-id': 4, element: 'int', 'element-required': true,
      } : 'int';
      const schema = {
        type: 'struct',
        'schema-id': 0,
        fields: [
          { id: 1, name: 'first', type, required: true },
          { id: 2, name: 'gap', type: 'binary', required: true },
          { id: 3, name: 'last', type: 'int', required: true },
        ],
      };
      const rows = Array.from({ length: 512 }, (_, id) => ({
        first: nested ? [id, id + 1] : id,
        gap: Buffer.alloc(128),
        last: id + 1,
      }));
      const bytes = encodeParquet(schema, rows, {
        'write.parquet.compression-codec': 'gzip',
        'write.parquet.encoding.column.first': 'plain',
        'write.parquet.encoding.column.gap': 'plain',
        'write.parquet.encoding.column.last': 'plain',
        'write.parquet.page-row-limit': '64',
      });
      const metadata = parquetMetadata(bytes);
      const [first, , last] = metadata.row_groups[0].columns.map(
        ({ meta_data: column }) =>
          Number(column.dictionary_page_offset ?? column.data_page_offset),
      );
      const reads = [];
      const file = {
        byteLength: bytes.length,
        async slice(start, end) {
          reads.push([start, end]);
          return Uint8Array.from(bytes.subarray(start, end)).buffer;
        },
      };
      const options = {
        file, metadata,
        columns: ['first', 'last'],
      };
      await readParquetChunks(options);
      assert.ok(reads.some(([start, end]) => start <= first && first < end));
      assert.ok(reads.some(([start, end]) => start <= last && last < end));
      reads.length = 0;
      const firstBytes = Number(
        metadata.row_groups[0].columns[0].meta_data.total_compressed_size,
      );
      const retention = parquetGroupRetention(
        new ReadAheadBufferBudget(firstBytes), () => true,
      );
      try {
        await assert.rejects(
          readParquetChunks({ ...options, retention }),
          ParquetReadAheadCapacityError,
        );
        assert.deepEqual(reads, [[first, first + firstBytes]]);
      } finally {
        retention.release();
      }
    },
  );
}

test('small disjoint Parquet columns can start together within the budget',
  async () => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'first', type: 'int', required: true },
        { id: 2, name: 'gap', type: 'binary', required: true },
        { id: 3, name: 'last', type: 'int', required: true },
      ],
    };
    const rows = Array.from({ length: 512 }, (_, index) => ({
      first: index, gap: Buffer.alloc(128), last: index + 1,
    }));
    const bytes = encodeParquet(schema, rows, {
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    });
    const metadata = parquetMetadata(bytes);
    const [first, , last] = metadata.row_groups[0].columns.map(
      ({ meta_data: column }) => [
        Number(column.data_page_offset), Number(column.total_compressed_size),
      ],
    );
    assert.ok(last[0] - (first[0] + first[1]) > 8192);
    const calls = [];
    const started = Promise.withResolvers();
    const resume = Promise.withResolvers();
    const budget = new ReadAheadBufferBudget(64 * 1024);
    const retention = parquetGroupRetention(budget, () => true);
    const read = readParquetChunks({
      file: {
        byteLength: bytes.length,
        async slice(start, end) {
          calls.push([start, end - start]);
          if (start === first[0]) {
            started.resolve();
            await resume.promise;
          }
          return Uint8Array.from(bytes.subarray(start, end)).buffer;
        },
      },
      metadata, columns: ['first', 'last'], retention,
    });
    try {
      await started.promise;
      await nextTick();
      assert.deepEqual([...calls], [first, last]);
    } finally {
      resume.resolve();
      try {
        await read;
      } finally {
        retention.release();
      }
    }
    const release = budget.tryReserve(64 * 1024);
    assert.equal(typeof release, 'function');
    release();
  },
);

test('Parquet group read-ahead holds buffers until consumption', async () => {
  const budget = new ReadAheadBufferBudget(8);
  const output = streamParquetGroups(
    [{ index: 0 }, { index: 1 }], 2,
    async ({ index }, retention) => {
      retention?.retain(columns(new Uint8Array(8)));
      return batch(index);
    },
    { [readAheadBufferBudget]: budget },
  );
  assert.deepEqual([...(await output.next()).value], [{ index: 0 }]);
  assert.equal(budget.tryReserve(1), undefined);
  assert.deepEqual([...(await output.next()).value], [{ index: 1 }]);
  assert.equal(budget.tryReserve(1), undefined);
  await output.return();
  const release = budget.tryReserve(8);
  assert.equal(typeof release, 'function');
  release();
});

test('oversized Parquet groups are retried in scan order', async () => {
  const budget = new ReadAheadBufferBudget(7);
  const reads = [];
  const output = streamParquetGroups(
    [{ index: 0 }, { index: 1 }], 2,
    async ({ index }, retention) => {
      reads.push(index);
      retention?.retain(columns(new Uint8Array(8)));
      return batch(index);
    },
    { [readAheadBufferBudget]: budget },
  );
  assert.deepEqual([...(await output.next()).value], [{ index: 0 }]);
  assert.deepEqual(reads, [0, 1]);
  assert.deepEqual([...(await output.next()).value], [{ index: 1 }]);
  assert.deepEqual(reads, [0, 1, 1]);
  assert.equal((await output.next()).done, true);
});

test('a later Parquet file waits for demand or cancellation', async () => {
  for (const cancelled of [false, true]) {
    const budget = new ReadAheadBufferBudget(7);
    const controller = new AbortController();
    const demand = new ReadAheadDemand(controller.signal);
    let reads = 0;
    const output = streamParquetGroups(
      [{ index: 0 }], 1,
      async ({ index }, retention) => {
        reads++;
        retention?.retain(columns(new Uint8Array(8)));
        return batch(index);
      },
      { [readAheadBufferBudget]: budget, [readAheadDemand]: demand },
    );
    const next = output.next();
    const pending = Symbol();
    try {
      assert.equal(await Promise.race([
        next, nextTick().then(() => pending),
      ]), pending);
      assert.equal(reads, 1);
      if (cancelled) {
        const error = new Error('cancelled scan');
        controller.abort(error);
        await assert.rejects(next, (reason) => reason === error);
        assert.equal(reads, 1);
      } else {
        demand.request();
        assert.deepEqual([...(await next).value], [{ index: 0 }]);
        assert.equal(reads, 2);
      }
    } finally {
      controller.abort();
      await output.return();
    }
  }
});

test('small buffered Parquet files preserve Arrow integer range selection',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-buffered-range-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'amount', type: 'int', required: true },
      ],
    };
    const rows = Array.from({ length: 96 }, (_, id) => ({
      id, amount: (id * 7) % 31 - 15,
    }));
    const local = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      durability: 'buffered',
      properties: { 'write.parquet.compression-codec': 'snappy' },
    });
    const written = await local.append(rows, { maxRowsPerFile: 32 });
    const dataReads = new Map();
    const io = {
      read: localFileIO.read,
      readRange: checkedRangeReader(async (path, offset, length, size) => {
        const bytes = await localFileIO.read(path);
        if (size !== undefined) {
          assert.equal(BigInt(bytes.length), size);
        }
        if (path.endsWith('.parquet')) {
          const reads = dataReads.get(path) ?? [];
          reads.push([offset, length, bytes.length]);
          dataReads.set(path, reads);
        }
        const start = Number(offset);
        return bytes.subarray(start, start + length);
      }),
    };
    const table = await IcebergTable.fromMetadata(written.metadataLocation, io);
    const where = { op: 'and', predicates: [
      { op: 'gte', column: 'id', value: 19 },
      { op: 'lt', column: 'id', value: 77 },
    ] };
    const columns = ['amount', 'id'];
    const batches = await Array.fromAsync(scanArrow(table, { where, columns }));
    const values = batches.flatMap((batch) => Array.from(
      batch.columns[1], (id, row) => ({
        id, amount: batch.columns[0].get(row),
      }),
    ));
    assert.deepEqual(values, rows.slice(19, 77));
    assert.equal(dataReads.size, 3);
    for (const reads of dataReads.values()) {
      const [[offset, length, size]] = reads;
      assert.deepEqual([offset, length, reads.length], [0n, size, 1]);
    }

    await assert.rejects(Array.fromAsync(scanArrow(table, {
      where, columns, readLimits: { parquetPageValues: 1 },
    })), { icebergCode: 'DATA_SIZE_LIMIT' });
  },
);

test('Parquet range scans defer a group whose input cannot fit', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const rows = Array.from({ length: 30_000 }, (_, id) => ({ id }));
  const bytes = Buffer.from(encodeParquet(schema, rows, {
    'write.parquet.row-group-size-bytes': '32768',
    'write.parquet.page-row-limit': '2048',
    'write.parquet.encoding.column.id': 'plain',
    'write.parquet.compression-codec': 'uncompressed',
  }));
  const groups = parquetMetadata(bytes).row_groups;
  const [first, second] = groups.map(
    (group) => Number(group.columns[0].meta_data.data_page_offset),
  );
  for (const readAheadBufferBytes of [1, 1 << 20]) {
    const hasCapacity = readAheadBufferBytes > 1;
    const started = Promise.withResolvers();
    let reads = 0;
    const file = {
      size: bytes.length,
      async read(offset, length) {
        if (hasCapacity && offset === first) {
          await started.promise;
          await nextTick();
        } else if (offset === second) {
          reads++;
          started.resolve();
        }
        return bytes.subarray(offset, offset + length);
      },
    };
    const scan = decodeParquetFile(file, schema, {
      parquetRowGroupConcurrency: 2,
      parquetSerialDecode: true,
      readLimits: { readAheadBufferBytes },
    });
    const iterator = scan[Symbol.asyncIterator]();
    try {
      const firstRow = await iterator.next();
      assert.deepEqual(firstRow.value, rows[0]);
      assert.equal(reads, hasCapacity ? 1 : 0);
      const remainingRows = await Array.fromAsync(iterator);
      assert.deepEqual([firstRow.value, ...remainingRows], rows);
      assert.equal(reads, 1);
    } finally {
      await iterator.return();
    }
  }
});

test('whole-file reads wait for the active Parquet task', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-whole-file-ahead-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  let table = await LocalTable.create(directory, schema);
  table = await table.append([{ id: 1 }]);
  table = await table.append([{ id: 2 }]);
  const tasks = await table.planFiles();
  const paths = tasks.map(({ file }) => file.path);
  const reads = [];
  const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
    read(path, signal) {
      if (paths.includes(path)) {
        reads.push(path);
      }
      return localFileIO.read(path, signal);
    },
  });
  const scan = opened.scan({
    fileConcurrency: 2,
    readLimits: { readAheadBufferBytes: 1 },
  }, tasks);
  const iterator = scan[Symbol.asyncIterator]();
  try {
    const first = await iterator.next();
    assert.equal(first.done, false);
    await nextTick();
    assert.deepEqual(reads, paths.slice(0, 1));
    const rest = await Array.fromAsync(iterator);
    const ids = [first.value.id, ...rest.map(({ id }) => id)];
    assert.deepEqual(ids.sort(), [1, 2]);
    assert.deepEqual(reads, paths);
  } finally {
    await iterator.return();
  }
});
