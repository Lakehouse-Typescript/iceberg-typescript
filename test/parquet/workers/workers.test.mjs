import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { availableParallelism, tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setImmediate, setTimeout as delay } from 'node:timers/promises';
import { Worker } from 'node:worker_threads';
import { IcebergTable } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { localFileIO } from 'iceberg-typescript/storage';
import { readCompactStruct } from '../../../dist/parquet/thrift.js';
import { ParquetBatchEncoder } from '../../../dist/parquet/write/index.js';
import { decodeFlatParquetInWorker } from
  '../../../dist/parquet/read/worker-pool.js';

import { hasIdleParquetWriteWorkers } from
  '../../../dist/parquet/write/column/pool.js';

async function waitForWriteWorker(signal) {
  while (!hasIdleParquetWriteWorkers(3)) {
    await delay(25, undefined, { signal });
  }
}

test('skips worker requests for ineligible flat Parquet ranges', () => {
  const bytes = new Uint8Array([1]);
  const stringRange = {
    offset: 0,
    end: 1,
    rowStart: 0,
    rowEnd: 1,
    column: { type: 'BYTE_ARRAY' },
    element: { converted_type: 'UTF8' },
  };
  const decode = (input, ranges, packStrings = true, rowsPerRange = 1) =>
    decodeFlatParquetInWorker(
      input,
      0,
      ranges,
      packStrings,
      undefined,
      undefined,
      rowsPerRange,
    );

  assert.equal(decode(bytes, []), undefined);
  assert.equal(decode(bytes, [{
    ...stringRange,
    column: { type: 'INT32' },
  }]), undefined);
  assert.equal(decode(bytes, [stringRange], true, 2), undefined);
  assert.equal(decode(bytes, [{
    ...stringRange,
    column: { type: 'BOOLEAN' },
  }]), undefined);
  assert.equal(decode(bytes, [stringRange], false), undefined);
  assert.equal(decode(bytes, [{ ...stringRange, element: {} }]), undefined);
  assert.equal(decode(bytes, [{
    ...stringRange,
    rowEnd: 2_097_153,
  }]), undefined);
  assert.equal(decode(new Uint8Array(8 * 1024 * 1024 + 1), [stringRange]),
    undefined);

  const reason = new Error('cancel this range');
  assert.throws(
    () => decodeFlatParquetInWorker(
      bytes,
      0,
      [stringRange],
      true,
      AbortSignal.abort(reason),
      undefined,
      1,
    ),
    (error) => error === reason,
  );

  let requests = 0;
  assert.equal(decodeFlatParquetInWorker(
    bytes,
    0,
    [stringRange],
    true,
    undefined,
    () => requests++,
    1,
  ), undefined);
  assert.equal(requests, 1);
});

test('preserves the error code in Parquet worker replies', async (t) => {
  const worker = new Worker(
    new URL('../../../dist/parquet/read/flat-worker.js', import.meta.url),
  );
  t.after(() => worker.terminate());
  assert.deepEqual(await once(worker, 'message'), [{ ready: true }]);
  const reply = once(worker, 'message');
  worker.postMessage({
    bytes: new ArrayBuffer(0),
    start: 0,
    ranges: [{
      offset: 0,
      end: 0,
      rowStart: 0,
      rowEnd: 1,
      column: { type: 'INT32', codec: 'UNCOMPRESSED', num_values: 1n },
      element: { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' },
    }],
    packStrings: false,
  });
  const [result] = await reply;
  assert.equal(result.icebergCode, 'CORRUPT_DATA');
  assert.match(result.error.message, /row coverage/);
});

test(
  'cancels Parquet worker jobs and reuses the original input if a worker exits',
  {
    skip: availableParallelism() < 2,
    timeout: 45_000,
  },
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-parquet-workers-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'score', type: 'int', required: false },
        { id: 3, name: 'label', type: 'string', required: false },
      ],
    };
    const rows = Array.from({ length: 20_011 }, (_, id) => ({
      id,
      score: id % 9 ? 30 - (id % 68) : null,
      label: id % 7
        ? 'λ-' + createHash('sha256').update(String(id)).digest('hex')
        : null,
    }));
    let written = await LocalTable.create(directory, schema, {
      properties: {
        'write.parquet.compression-codec': 'zstd',
        'write.parquet.row-group-size-bytes': '8388608',
        'write.parquet.page-row-limit': '311',
      },
    });
    written = await written.append(rows);
    const table = await IcebergTable.fromMetadata(written.metadataLocation, {
      ...localFileIO,
    });
    const post = Worker.prototype.postMessage;
    const terminate = Worker.prototype.terminate;
    const unref = Worker.prototype.unref;
    let onDispatch;
    let dispatches = 0;
    let terminations = 0;
    let unrefs = 0;
    let exitOnDispatch = false;
    const registered = new WeakSet();
    let ready;
    Worker.prototype.terminate = function () {
      terminations++;
      return terminate.call(this);
    };
    Worker.prototype.unref = function () {
      unrefs++;
      const result = unref.call(this);
      if (!registered.has(this)) {
        registered.add(this);
        this.ref();
        ready = once(this, 'message', { signal: t.signal }).finally(() => {
          unref.call(this);
        });
        // The startup scan may still be running if the worker fails.
        void ready.catch(() => {});
      }
      return result;
    };
    Worker.prototype.postMessage = function (message, transferList) {
      if (!message?.ranges) {
        return post.call(this, message, transferList);
      }
      dispatches++;
      if (exitOnDispatch) {
        exitOnDispatch = false;
        void this.terminate();
        return;
      }
      const action = onDispatch?.(message);
      const result = post.call(this, message, transferList);
      action?.(this);
      return result;
    };
    t.after(() => {
      Worker.prototype.postMessage = post;
      Worker.prototype.terminate = terminate;
      Worker.prototype.unref = unref;
    });
    const scan = (options) =>
      Array.fromAsync(scanArrow(table, {
        batchSize: 719,
        fileConcurrency: 2,
        arrowStringEncoding: 'utf8',
        ...options,
      }));
    const values = (batches) =>
      batches.flatMap((batch) =>
        Array.from(batch.getChild('id'), (id, i) => ({
          id,
          score: batch.getChild('score').get(i),
          label: batch.getChild('label').get(i),
        })),
      );
    async function startWorker() {
      ready = undefined;
      assert.deepEqual(values(await scan()), rows);
      await setImmediate();
      assert.ok(ready, 'Expected the Arrow reader to start a worker');
      assert.deepEqual(await ready, [{ ready: true }]);
    }
    async function scanInWorker() {
      const before = dispatches;
      assert.deepEqual(values(await scan()), rows);
      assert.ok(dispatches > before, 'Expected an Arrow worker dispatch');
    }
    assert.deepEqual(values(await scan()), rows);
    await setImmediate();
    assert.equal(unrefs, 0);
    assert.equal(dispatches, 0);
    await startWorker();
    await scanInWorker();
    const longSchema = {
      type: 'struct', 'schema-id': 0,
      fields: [{id: 1, name: 'id', type: 'long', required: true}],
    };
    const longs = rows.map(({id}) => ({id: 9007199254740993n + BigInt(id)}));
    const longTable = await (await LocalTable.create(join(directory, 'longs'),
      longSchema, {properties: {'write.parquet.compression-codec': 'snappy'}}))
      .append(longs);
    const longReader = await IcebergTable.fromMetadata(
      longTable.metadataLocation,
      { ...localFileIO },
    );
    let dispatchedLong = false;
    onDispatch = (job) => {
      dispatchedLong ||= job.ranges.some(
        (range) => range.column.type === 'INT64',
      );
    };
    const batches = await Array.fromAsync(
      scanArrow(longReader, { fileConcurrency: 2 }),
    );
    assert.deepEqual(batches.flatMap(batch => Array.from(batch.getChild('id'))),
      longs.map(row => row.id));
    assert.ok(dispatchedLong, 'expected the worker to decode an INT64 column');
    const numericSchema = {
      type: 'struct', 'schema-id': 0,
      fields: ['long', 'float', 'double'].map((type, i) =>
        ({id: i + 1, name: 'v' + i, type, required: false})),
    };
    const numericRows = rows.map(({id}, i) => ({
      v0: i % 7 ? 9007199254740993n + BigInt(id) : null,
      v1: i % 5 ? id + 0.25 : null,
      v2: i % 3 ? id / 7 : null,
    }));
    const numeric = await (await LocalTable.create(join(directory, 'numeric'),
      numericSchema, {properties:
        {'write.parquet.compression-codec': 'snappy'}}))
      .append(numericRows);
    const reader = await IcebergTable.fromMetadata(
      numeric.metadataLocation, { ...localFileIO });
    const types = new Set();
    onDispatch = job => job.ranges.forEach(
      range => types.add(range.column.type));
    const result = await Array.fromAsync(scanArrow(
      reader, { fileConcurrency: 2 }));
    for (const { name } of numericSchema.fields) {
      assert.deepEqual(result.flatMap(batch =>
        Array.from(batch.getChild(name))),
        numericRows.map(row => row[name]));
    }
    assert.deepEqual(types, new Set(['INT64', 'FLOAT', 'DOUBLE']));
    onDispatch = undefined;
    const controller = new AbortController();
    const reason = new Error('stop the worker scan');
    let reply;
    onDispatch = () => (worker) => {
      reply = once(worker, 'message', { signal: t.signal });
      controller.abort(reason);
    };
    await assert.rejects(
      scan({ signal: controller.signal }),
      (error) => error === reason,
    );
    onDispatch = undefined;
    assert.ok(reply);
    await reply;
    await scanInWorker();
    assert.equal(terminations, 0);

    exitOnDispatch = true;
    assert.deepEqual(values(await scan()), rows);
    assert.equal(terminations, 1);

    onDispatch = undefined;
    await startWorker();
    await scanInWorker();
    let damaged = false;
    onDispatch = ({ bytes, ranges, start }) => {
      if (damaged) {
        return;
      }
      damaged = true;
      const reader = {
        view: new DataView(bytes),
        offset: ranges[0].offset - start,
      };
      readCompactStruct(reader);
      reader.view.setUint8(
        reader.offset,
        reader.view.getUint8(reader.offset) ^ 1,
      );
    };
    await assert.rejects(scan(), /Parquet page checksum mismatch/);
    assert.ok(damaged, 'Expected the worker to validate a damaged data page');
    onDispatch = undefined;
    await scanInWorker();
  },
);

test(
  'keeps Parquet data and metrics consistent when worker appends stop or retry',
  {
    skip: availableParallelism() < 2,
    timeout: 45_000,
  },
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-write-workers-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'label', type: 'string', required: false },
        { id: 3, name: 'score', type: 'int', required: true },
      ],
    };
    const properties = { 'write.parquet.page-row-limit': '8192' };
    const rows = Array.from({ length: 200_005 }, (_, id) => ({
      id,
      label: id % 9 ? '雪-' + (id % 101) : null,
      score: (id % 997) - 498,
    }));
    const serial = new ParquetBatchEncoder(schema, properties);
    const chunks = [
      serial.append(rows.slice(0, 100_000)),
      serial.append(rows.slice(100_000, 200_000)),
      serial.append(rows.slice(200_000)),
      serial.finish(),
    ].map((chunk) => chunk.bytes);
    const reference = Buffer.concat(chunks);
    const post = Worker.prototype.postMessage;
    let dispatches = 0;
    let onDispatch;
    Worker.prototype.postMessage = function (message, transferList) {
      const result = post.call(this, message, transferList);
      if (
        message?.schema &&
        transferList?.length === 1 &&
        message.columns?.[0]?.data instanceof Int32Array
      ) {
        dispatches++;
        onDispatch?.(this);
      }
      return result;
    };
    t.after(() => {
      Worker.prototype.postMessage = post;
    });
    const create = (name) =>
      LocalTable.create(join(directory, name), schema, { properties });
    async function verify(table) {
      const [{ file }, ...rest] = await table.planFiles();
      assert.equal(rest.length, 0);
      assert.equal(file.recordCount, BigInt(rows.length));
      assert.equal(file.fileSize, BigInt(reference.length));
      assert.deepEqual(
        Buffer.from(await localFileIO.read(file.path)),
        reference,
      );
    }

    await verify(await (await create('warmup')).append(rows));
    await waitForWriteWorker(t.signal);
    await verify(await (await create('parallel')).append(rows));
    assert.ok(dispatches, 'Expected the Parquet appender to dispatch a job');

    const bufferedRows = rows.slice(0, 30_000);
    const bufferedReference = new ParquetBatchEncoder(schema, properties);
    const bufferedBytes = Buffer.concat([
      bufferedReference.append(bufferedRows).bytes,
      bufferedReference.finish().bytes,
    ]);
    const rollingDispatches = dispatches;
    const buffered = await (await create('buffered')).append(bufferedRows);
    const [{ file }, ...rest] = await buffered.planFiles();
    assert.equal(rest.length, 0);
    assert.equal(file.recordCount, BigInt(bufferedRows.length));
    assert.deepEqual(
      Buffer.from(await localFileIO.read(file.path)),
      bufferedBytes,
    );
    assert.ok(dispatches > rollingDispatches, 'Expected a buffered job');

    const controller = new AbortController();
    const reason = new Error('stop the worker append');
    onDispatch = () => controller.abort(reason);
    const aborted = await create('aborted');
    await assert.rejects(
      aborted.append(bufferedRows, { signal: controller.signal }),
      (error) => error === reason,
    );
    assert.equal(await (await aborted.refresh()).countRows(), 0n);

    let exited = false;
    onDispatch = (worker) => {
      if (exited) {
        return;
      }
      exited = true;
      void worker.terminate();
    };
    await waitForWriteWorker(t.signal);
    await verify(await (await create('retry')).append(rows));
    assert.ok(exited, 'Expected a worker to exit with a live append');
  },
);

test(
  'refills the worker queue for small partitions and keeps their files after a worker exit',
  {
    skip: availableParallelism() < 2,
    timeout: 45_000,
  },
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-partition-workers-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'amount', type: 'int', required: true },
        { id: 3, name: 'shard', type: 'int', required: true },
      ],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 3,
          'field-id': 1000,
          name: 'shard',
          transform: 'identity',
        },
      ],
    };
    const rows = Array.from({ length: 8 * 4096 }, (_, id) => ({
      id,
      amount: (id * 31) % 1009,
      shard: id % 8,
    }));
    const properties = {
      'write.parquet.page-row-limit': '1024',
      'write.parquet.bloom-filter-enabled.column.amount': 'true',
    };
    const create = (name) =>
      LocalTable.create(join(directory, name), schema, {
        partitionSpec,
        properties,
        durability: 'buffered',
      });
    const files = async (table) => {
      const plan = await table.planFiles();
      assert.equal(plan.length, 8);
      const ordered = plan
        .map(({ file }) => file)
        .sort((left, right) => left.partition.shard - right.partition.shard);
      return Promise.all(
        ordered.map(async (file, index) => {
          assert.equal(file.partition.shard, index);
          assert.equal(file.recordCount, 4096n);
          return {
            bytes: await localFileIO.read(file.path),
            lower: file.lowerBounds,
            upper: file.upperBounds,
          };
        }),
      );
    };
    const reference = await files(
      await (
        await create('serial')
      ).append(rows, { partitionWriter: { mode: 'bounded' } }),
    );
    const post = Worker.prototype.postMessage;
    let dispatches = 0;
    let exitOn = Infinity;
    let exited = false;
    Worker.prototype.postMessage = function (message, transferList) {
      if (
        message?.fullFile === true &&
        message.count === 4096 &&
        message.columns?.length === 3
      ) {
        assert.ok(
          message.columns.every(
            ({ data }) => data.buffer instanceof SharedArrayBuffer,
          ),
        );
        assert.equal(transferList.length, 0);
        if (++dispatches === exitOn) {
          exited = true;
          void this.terminate();
          return;
        }
      }
      return post.call(this, message, transferList);
    };
    t.after(() => {
      Worker.prototype.postMessage = post;
    });

    await waitForWriteWorker(t.signal);
    const table = await (await create('parallel')).append(rows);
    assert.ok(dispatches > 3, 'Expected the writer to refill the queue');
    assert.deepEqual(await files(table), reference);

    exitOn = dispatches + 2;
    const retried = await (await create('recovered')).append(rows);
    assert.ok(exited, 'Expected a worker to exit during the append');
    assert.deepEqual(await files(retried), reference);
  },
);
