import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

async function localTable(t) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-execution-metrics-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const empty = await LocalTable.create(directory, schema);
  return empty.append([{ id: 1 }, { id: 2 }, { id: 3 }], {
    maxRowsPerFile: 1,
  });
}

function captureReport() {
  const delivered = Promise.withResolvers();
  return {
    report: delivered.promise,
    receive(report) {
      delivered.resolve(report);
    },
  };
}

test('reports completed scan work and keeps observer failures isolated',
  async (t) => {
    const table = await localTable(t);
    const capture = captureReport();
    const reads = [];
    const tasks = [];
    const rows = await Array.fromAsync(table.scan({
      executionMetricsReporter: async (report) => {
        capture.receive(report);
        throw new Error('Reporter unavailable');
      },
      readObserver(path, bytes) {
        reads.push({ path, bytes });
      },
      dataFileObserver(path) {
        tasks.push(path);
      },
    }));
    const report = await capture.report;

    assert.deepEqual(rows, [{ id: 1 }, { id: 2 }, { id: 3 }]);
    assert.equal(report.termination, 'completed');
    assert.ok(report.elapsedNs >= 0n);
    assert.equal(
      report.storageReadBytes,
      BigInt(reads.reduce((sum, read) => sum + read.bytes, 0)),
    );
    assert.ok(report.storageReadBytes > 0n);
    assert.equal(report.dataFileTasksStarted, tasks.length);
    assert.equal(tasks.length, 3);
    assert.ok(reads.every(({ path }) => typeof path === 'string'));
  });

test('reports when the consumer stops before exhausting the scan', async (t) => {
  const table = await localTable(t);
  const capture = captureReport();
  const scan = table.scan({
    executionMetricsReporter: capture.receive,
  });

  assert.equal((await scan.next()).done, false);
  await scan.return();

  assert.equal((await capture.report).termination, 'consumer-stopped');
});

test('reports cancellation and preserves the original scan error', async (t) => {
  const table = await localTable(t);
  const capture = captureReport();
  const controller = new AbortController();
  const scan = table.scan({
    signal: controller.signal,
    executionMetricsReporter: capture.receive,
  });
  const reason = new Error('caller stopped the scan');

  assert.equal((await scan.next()).done, false);
  controller.abort(reason);
  await assert.rejects(scan.next(), (error) => error === reason);

  assert.equal((await capture.report).termination, 'cancelled');
});

test('reports failures while propagating the data read error', async (t) => {
  const table = await localTable(t);
  const [task] = await table.planFiles();
  const failure = new Error('data file read failed');
  const io = {
    ...localFileIO,
    async read(path, signal) {
      if (path === task.file.path) {
        throw failure;
      }
      return localFileIO.read(path, signal);
    },
    async readRange(path, offset, length, expectedSize, signal) {
      if (path === task.file.path) {
        throw failure;
      }
      return localFileIO.readRange(
        path, offset, length, expectedSize, signal,
      );
    },
  };
  const opened = await IcebergTable.fromMetadata(table.metadataLocation, io);
  const capture = captureReport();

  await assert.rejects(
    Array.fromAsync(opened.scan({
      executionMetricsReporter: capture.receive,
    })),
    (error) => error === failure,
  );

  const report = await capture.report;
  assert.equal(report.termination, 'failed');
  assert.equal(report.dataFileTasksStarted, 1);
});
