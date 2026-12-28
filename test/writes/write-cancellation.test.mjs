import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { test } from 'node:test';
import { createAzureFileIO } from '../../dist/entrypoints/azure.js';
import { createGcsFileIO } from '../../dist/entrypoints/gcs.js';
import { createMetadata, RestCatalog } from '../../dist/index.js';
import { createS3FileIO } from '../../dist/entrypoints/s3.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';
import { writeInput } from '../../dist/write/control.js';
import {
  directory,
  files,
  json,
  rows,
  schema,
} from './write-control-fixture.mjs';

test('plain write inputs need no abort listeners and still close on abort',
  async (t) => {
    const controller = new AbortController();
    const { signal } = controller;
    const listen = t.mock.method(signal, 'addEventListener');
    let closed = 0;
    const reason = new Error('stop between rows');
    function* input() {
      try {
        yield* rows;
        queueMicrotask(() => controller.abort(reason));
        yield { id: 3n };
      } finally {
        closed++;
      }
    }
    const received = [];
    await assert.rejects(async () => {
      for await (const row of writeInput(input(), signal)) {
        received.push(row);
      }
    }, (error) => error === reason);
    assert.deepEqual(received, rows);
    assert.equal(closed, 1);
    assert.equal(listen.mock.callCount(), 0);
  },
);

test('a synchronous producer can yield a pending row and still be cancelled',
  { timeout: 5000 },
  async () => {
    const controller = new AbortController();
    const reason = new Error('stop waiting for row');
    let closed = false;
    function* input() {
      try {
        yield rows[0];
        yield {
          // oxlint-disable-next-line unicorn/no-thenable
          then() {
            controller.abort(reason);
          },
        };
      } finally {
        closed = true;
      }
    }
    await assert.rejects(
      Array.fromAsync(writeInput(input(), controller.signal)),
      (error) => error === reason,
    );
    assert.ok(closed);
  },
);

test(
  'an aborted append stops waiting for an async row producer and removes completed files',
  { timeout: 5000 },
  async (t) => {
    const path = await directory(t);
    const table = await LocalTable.create(path, schema);
    const original = await files(path);
    const controller = new AbortController();
    const reason = new Error('cancel blocked input');
    const waiting = Promise.withResolvers();
    const resume = Promise.withResolvers();
    const closed = Promise.withResolvers();
    async function* input() {
      try {
        yield rows[0];
        waiting.resolve();
        await resume.promise;
        yield rows[1];
      } finally {
        closed.resolve();
      }
    }
    const writing = table.append(input(), {
      maxRowsPerFile: 1,
      format: 'parquet',
      signal: controller.signal,
    });
    const rejected = assert.rejects(writing, (error) => error === reason);
    try {
      await waiting.promise;
      controller.abort(reason);
      await rejected;
      assert.deepEqual(await files(path), original);
    } finally {
      resume.resolve();
    }
    await closed.promise;
  },
);

test(
  'a cancelled SQLite batch cleans staged table metadata and leaves all table pointers in place',
  async (t) => {
    const path = await directory(t);
    const warehouse = join(path, 'warehouse');
    const catalog = await SQLiteCatalog.open(join(path, 'catalog.db'), {
      warehouse,
    });
    t.after(() => catalog.close());
    const ids = ['left', 'right'].map((name) => ({
      namespace: ['test'],
      name,
    }));
    catalog.createNamespace(['test']);
    const baseline = await Promise.all(
      ids.map((id) => catalog.createTable(id, schema)),
    );
    const original = await files(warehouse);
    const controller = new AbortController();
    const reason = new Error('cancel SQLite commit');
    let last;
    await assert.rejects(
      catalog.transaction(
        ids,
        async (tx) => {
          for (const id of ids) {
            await tx.table(id).append(rows, { format: 'parquet' });
          }
        },
        {
          signal: controller.signal,
          onProgress(event) {
            last = event;
            if (event.phase === 'commit') {
              controller.abort(reason);
            }
          },
        },
      ),
      (error) => error === reason,
    );
    assert.equal(last.phase, 'commit');
    assert.equal(last.filesWritten, 6);
    assert.deepEqual(await files(warehouse), original);
    assert.deepEqual(
      await Promise.all(
        ids.map(async (id) => (await catalog.loadTable(id)).metadataLocation),
      ),
      baseline.map((table) => table.metadataLocation),
    );
  },
);

test(
  'REST uploads receive the abort signal and completed uploads are cleaned before publication',
  { timeout: 5000 },
  async () => {
    const id = { namespace: ['test'], name: 'writes' };
    const metadata = createMetadata('file:///warehouse/writes', schema);
    const controller = new AbortController();
    const reason = new Error('cancel upload');
    const waiting = Promise.withResolvers();
    let writes = 0;
    const staged = new Set();
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => ({
        async read() {
          assert.fail('read from empty table');
        },
        async write(path, _bytes, signal) {
          assert.equal(signal, controller.signal);
          if (++writes === 1) {
            staged.add(path);
            return;
          }
          await new Promise((_resolve, reject) => {
            signal.addEventListener('abort', () => reject(signal.reason), {
              once: true,
            });
            waiting.resolve();
          });
        },
        async delete(path) {
          staged.delete(path);
        },
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return json({});
        }
        assert.equal(request.method, 'GET');
        return json({
          metadata,
          'metadata-location': metadata.location + '/metadata/v1.metadata.json',
        });
      },
    });
    const writing = catalog.append(id, rows, {
      maxRowsPerFile: 1,
      format: 'parquet',
      signal: controller.signal,
    });
    const rejected = assert.rejects(writing, (error) => error === reason);
    await waiting.promise;
    controller.abort(reason);
    await rejected;
    assert.equal(staged.size, 0);
  },
);

test(
  'built-in cloud adapters abort an in-flight upload',
  { timeout: 10000 },
  async (t) => {
    const backends = [
      [
        'S3',
        's3://bucket/table/data/file.parquet',
        (endpoint) =>
          createS3FileIO({
            endpoint,
            pathStyle: true,
            credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
          }),
      ],
      [
        'GCS',
        'gs://bucket/table/data/file.parquet',
        (endpoint) => createGcsFileIO({ endpoint }),
      ],
      [
        'Azure',
        'abfss://container@account.dfs.core.windows.net/table/data/file.p' +
          'arquet',
        (endpoint) =>
          createAzureFileIO({
            endpoints: { 'account.dfs.core.windows.net': endpoint },
          }),
      ],
    ];
    for (const [name, location, create] of backends) {
      await t.test(name, async (subtest) => {
        const waiting = Promise.withResolvers();
        const server = createServer((request) => {
          request.resume();
          request.once('end', () => waiting.resolve());
        });
        server.listen(0, '127.0.0.1');
        subtest.after(() => {
          server.closeAllConnections();
          return new Promise((resolve) => server.close(resolve));
        });
        await once(server, 'listening');
        const io = create('http://127.0.0.1:' + server.address().port);
        subtest.after(() => io.destroy?.());
        const controller = new AbortController();
        const done = assert.rejects(
          io.write(location, Uint8Array.of(1, 2, 3), controller.signal),
          { name: 'AbortError' },
        );
        await waiting.promise;
        controller.abort();
        await done;
      });
    }
  },
);
