import { waitForAbort } from './scan-task-fixture.mjs';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  IcebergTable,
  RestCatalog,
  createMetadata,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { createAzureFileIO } from '../../dist/entrypoints/azure.js';
import { createGcsFileIO } from '../../dist/entrypoints/gcs.js';
import { createS3FileIO } from '../../dist/entrypoints/s3.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { withReadSignal } from '../../dist/io/files/file-io.js';
import { readMetadataArtifact } from '../../dist/io/local/file-io.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

async function localTable(t) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-scan-cancel-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const table = await LocalTable.create(directory, schema, {
    formatVersion: 3,
  });
  return table.append([{ id: 1n }, { id: 2n }, { id: 3n }], {
    maxRowsPerFile: 1,
  });
}

test(
  'aborting a local scan interrupts manifest planning and preserves the caller reason',
  { timeout: 10000 },
  async (t) => {
    const table = await localTable(t);
    const manifestList = selectSnapshot(table.metadata)['manifest-list'];
    let entered = Promise.withResolvers();
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      read(path, signal) {
        return path === manifestList
          ? waitForAbort(signal, entered)
          : localFileIO.read(path, signal);
      },
    });
    const controller = new AbortController();
    const reason = new Error('caller stopped planning');
    const scan = opened.scan({ signal: controller.signal });
    const rejected = assert.rejects(scan.next(), (error) => error === reason);
    await entered.promise;
    controller.abort(reason);
    await rejected;
    assert.equal((await scan.next()).done, true);
    await assert.rejects(
      opened.scanColumns({ signal: controller.signal }).next(),
      (error) => error === reason,
    );

    entered = Promise.withResolvers();
    const returning = opened.scan({ fileConcurrency: 2 });
    const interrupted = assert.rejects(returning.next(), {
      name: 'AbortError',
    });
    await entered.promise;
    assert.equal((await returning.return()).done, true);
    await interrupted;
  },
);

test('a replaced scoped artifact reader still handles the read', async (t) => {
  const table = await localTable(t);
  const manifestList = selectSnapshot(table.metadata)['manifest-list'];
  const inner = withReadSignal(localFileIO, new AbortController().signal);
  const io = withReadSignal(inner, new AbortController().signal);
  const replacement = Uint8Array.of(1, 2, 3);
  inner.read = async (location) => {
    assert.equal(location, manifestList);
    return replacement;
  };
  assert.equal(await readMetadataArtifact(io, manifestList), replacement);
});

test(
  'changelog cancellation interrupts manifest and data reads',
  { timeout: 10000 },
  async (t) => {
    const table = await localTable(t);
    const manifestList = selectSnapshot(table.metadata)['manifest-list'];
    const [file] = await table.planFiles();
    const reason = new Error('caller stopped reading changes');
    await assert.rejects(
      table.scanChanges({ signal: AbortSignal.abort(reason) }).next(),
      (error) => error === reason,
    );

    for (const stalled of [manifestList, file.file.path]) {
      const entered = Promise.withResolvers();
      const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
        read(path, signal) {
          return path === stalled
            ? waitForAbort(signal, entered)
            : localFileIO.read(path, signal);
        },
      });
      const controller = new AbortController();
      const changes = opened.scanChanges({ signal: controller.signal });
      const rejected = assert.rejects(
        changes.next(),
        (error) => error === reason,
      );
      await entered.promise;
      controller.abort(reason);
      await rejected;
      assert.equal((await changes.next()).done, true);
    }
  },
);

test(
  'aborting a prefetched row scan discards buffered rows and keeps its original reason',
  { timeout: 10000 },
  async (t) => {
    const existing = await localTable(t);
    const appended = [{ id: 10n }, { id: 11n }, { id: 12n }, { id: 13n }];
    const table = await existing.append(appended, { maxRowsPerFile: 2 });
    const tasks = (await table.planFiles()).filter(
      ({ file }) => file.recordCount === 2n,
    );
    const expected = await Array.fromAsync(table.scan({}, tasks));
    assert.equal(expected.length, 4);
    for (const batched of [false, true]) {
      const caller = new AbortController();
      const options = { fileConcurrency: 2, signal: caller.signal };
      const scan = batched
        ? table.scanRowBatches({ ...options, batchSize: 1 }, tasks)
        : table.scan(options, tasks);
      assert.deepEqual(
        (await scan.next()).value,
        batched ? [expected[0]] : expected[0],
      );
      const reason = new Error('cancel with decoded rows waiting');
      caller.abort(reason);
      await assert.rejects(scan.next(), (error) => error === reason);
      assert.deepEqual(await scan.next(), { done: true, value: undefined });
    }
    assert.deepEqual(
      await Array.fromAsync(table.scan({ fileConcurrency: 2 }, tasks)),
      expected,
    );
  },
);

test(
  'returning a local scan cancels pending file reads and leaves its external signal active',
  { timeout: 10000 },
  async (t) => {
    const table = await localTable(t);
    const tasks = await table.planFiles();
    const reads = [];
    const entered = Promise.withResolvers();
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(path, signal) {
        reads.push(path);
        return path === tasks[1].file.path
          ? waitForAbort(signal, entered)
          : localFileIO.read(path, signal);
      },
    });
    reads.length = 0;
    const caller = new AbortController();
    const options = { signal: caller.signal, fileConcurrency: 2, batchSize: 1 };
    const scan = opened.scanColumns(options, tasks);
    assert.equal((await scan.next()).value.rowCount, 1);
    await entered.promise;
    assert.equal((await scan.return()).done, true);
    assert.equal(caller.signal.aborted, false);
    assert.deepEqual(
      reads,
      tasks.slice(0, 2).map((task) => task.file.path),
    );
    assert.equal(
      (await Array.fromAsync(opened.scan(options, tasks.slice(0, 1)))).length,
      1,
    );
  },
);

test(
  'a Parquet file failure cancels stalled files and preserves the ordered error',
  { timeout: 10000 },
  async (t) => {
    const table = await localTable(t);
    const tasks = await table.planFiles();
    const [, failed, stalled] = tasks.map((task) => task.file.path);
    const [expected] = await Array.fromAsync(table.scan({}, tasks.slice(0, 1)));
    const entered = Promise.withResolvers();
    const failure = new Error('could not read the second file');
    let cancelled = false;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      async read(path, signal) {
        if (path === stalled) {
          try {
            return await waitForAbort(signal, entered);
          } finally {
            cancelled = signal?.aborted;
          }
        }
        if (path === failed) {
          await entered.promise;
          throw failure;
        }
        return localFileIO.read(path, signal);
      },
    });
    const scan = opened.scan({ fileConcurrency: 3 }, tasks);
    assert.deepEqual(await scan.next(), { done: false, value: expected });
    await assert.rejects(scan.next(), (error) => error === failure);
    assert.equal(cancelled, true);
    assert.equal((await scan.next()).done, true);
  },
);

const providers = [
  {
    name: 'S3',
    root: 's3://warehouse/events',
    open: (endpoint) =>
      createS3FileIO({
        endpoint,
        pathStyle: true,
        credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
      }),
  },
  {
    name: 'GCS',
    root: 'gs://warehouse/events',
    open: (endpoint) => createGcsFileIO({ endpoint, token: 'test' }),
  },
  {
    name: 'Azure',
    root: 'abfss://warehouse@icebergtest.dfs.core.windows.net/events',
    open: (endpoint) =>
      createAzureFileIO({
        endpoints: { 'icebergtest.blob.core.windows.net': endpoint },
      }),
  },
];

for (const { name, root, open } of providers) {
  test(
    `closing a REST scan cancels an in-flight ${name} range response body`,
    { timeout: 10000 },
    async (t) => {
      const first = Buffer.from(encodeParquet(schema, [{ id: 1n }]));
      const second = Buffer.from(encodeParquet(schema, [{ id: 2n }]));
      const entered = Promise.withResolvers();
      const disconnected = Promise.withResolvers();
      const requests = [];
      const server = createServer((request, reply) => {
        requests.push([request.method, request.headers.range]);
        const later = request.url.includes('later.parquet');
        const object = later ? second : first;
        if (
          request.method !== 'GET' ||
          request.headers.range !== `bytes=0-${object.length - 1}`
        ) {
          return reply.writeHead(400).end();
        }
        reply.writeHead(206, {
          'content-range': `bytes 0-${object.length - 1}/${object.length}`,
          'content-length': object.length,
        });
        if (!later) {
          return reply.end(object);
        }
        reply.once('close', disconnected.resolve);
        reply.write(object.subarray(0, 1));
        entered.resolve();
      }).listen(0, '127.0.0.1');
      await once(server, 'listening');
      t.after(
        () =>
          new Promise((resolve) => {
            server.close(resolve);
            server.closeAllConnections();
          }),
      );
      const io = open(`http://127.0.0.1:${server.address().port}`);
      if (io.destroy) {
        t.after(() => io.destroy());
      }
      const snapshotId = 1n;
      const metadata = {
        ...createMetadata(root, schema, { formatVersion: 2 }),
        'current-snapshot-id': snapshotId,
        snapshots: [
          {
            'snapshot-id': snapshotId,
            'timestamp-ms': 1,
            'manifest-list': root + '/unused.avro',
          },
        ],
      };
      const files = [first, second].map((bytes, index) => ({
        'data-file': {
          'file-path': root + '/' + (index ? 'later.parquet' : 'first.parquet'),
          'file-format': 'parquet',
          'file-size-in-bytes': bytes.length,
          'record-count': 1,
          'spec-id': 0,
          partition: [],
          content: 'data',
        },
      }));
      let plan = files;
      const tablePath = '/v1/namespaces/test/tables/events';
      const response = (body) => new Response(stringifyIcebergJson(body));
      const catalog = await RestCatalog.connect('http://catalog.invalid', {
        fileIO: () => io,
        async fetch(url) {
          if (url.pathname === '/v1/config') {
            return response({
              endpoints: [
                'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
              ],
            });
          }
          if (url.pathname === tablePath) {
            return response({ metadata });
          }
          assert.equal(url.pathname, tablePath + '/plan');
          return response({ status: 'completed', 'file-scan-tasks': plan });
        },
      });
      const id = { namespace: ['test'], name: 'events' };
      const scan = catalog.scanColumns(id, {
        batchSize: 1,
        fileConcurrency: 2,
      });
      const batches = [];
      for await (const batch of scan) {
        batches.push(batch);
        await entered.promise;
        break;
      }
      assert.deepEqual(batches, [{ rowCount: 1, columns: { id: [1n] } }]);
      await disconnected.promise;
      assert.equal(requests.length, 2);
      plan = files.slice(0, 1);
      assert.deepEqual(await Array.fromAsync(catalog.scan(id)), [{ id: 1n }]);
    },
  );
}
