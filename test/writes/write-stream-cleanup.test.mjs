import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { TransactionFiles } from '../../dist/commit/transaction-files.js';
import { directory, rows, schema } from './write-rolling-fixture.mjs';

test(
  'transaction cleanup waits for a pending stream open and aborts only the writer it acquired',
  async (t) => {
    const root = await directory(t);
    const path = join(root, 'unpublished.parquet');
    const gate = Promise.withResolvers();
    const files = new TransactionFiles({
      ...localFileIO,
      async createWriter(...args) {
        await gate.promise;
        return localFileIO.createWriter(...args);
      },
    });
    const pending = files.io.createWriter(path);
    const failed = assert.rejects(pending, /transaction is closed/);
    files.close();
    const cleanup = files.cleanup();
    gate.resolve();
    await Promise.all([failed, cleanup]);
    await assert.rejects(localFileIO.read(path), { code: 'ENOENT' });
  },
);

test(
  'closing a transaction during stream finalization removes the uncommitted file',
  async (t) => {
    const root = await directory(t);
    const path = join(root, 'unpublished.avro');
    const gate = Promise.withResolvers();
    const files = new TransactionFiles({
      ...localFileIO,
      async createWriter(...args) {
        const stage = await localFileIO.createWriter(...args);
        return {
          ...stage,
          async finish() {
            await gate.promise;
            await stage.finish();
          },
        };
      },
    });
    const stage = await files.io.createWriter(path);
    await stage.append(Buffer.from('unfinished'));
    const failed = assert.rejects(stage.finish(), /transaction is closed/);
    files.close();
    const cleanup = files.cleanup();
    gate.resolve();
    await Promise.all([failed, cleanup]);
    await assert.rejects(localFileIO.read(path), { code: 'ENOENT' });
  },
);

test('transaction cleanup aborts an idle stream once', async (t) => {
  const root = await directory(t);
  const path = join(root, 'unfinished.avro');
  const files = new TransactionFiles(localFileIO);
  const stage = await files.io.createWriter(path);
  await stage.append(Buffer.from('unfinished'));
  files.close();
  await files.cleanup();
  await stage.abort();
  await assert.rejects(localFileIO.read(path), { code: 'ENOENT' });
});

test('transaction cleanup protects staged cloud files by identity', async () => {
  const removed = [];
  const files = new TransactionFiles({
    async write() {},
    async delete(path) {
      removed.push(path);
    },
  });
  const manifest = 's3://warehouse/manifest.avro';
  const data = 's3://warehouse/data.avro';
  const abandoned = 's3://warehouse/abandoned.avro';
  for (const path of [manifest, data, abandoned]) {
    await files.io.write(path, Uint8Array.of(1));
  }
  files.addDependencies(manifest, ['s3a://warehouse/data.avro']);
  files.close();
  await files.cleanup({
    snapshots: [{ 'manifest-list': 's3n://warehouse/manifest.avro' }],
  });
  assert.deepEqual(removed, [abandoned]);
});

test('a local staged writer preserves a previously created file', async (t) => {
  const root = await directory(t);
  const path = join(root, 'exclusive');
  await localFileIO.write(path, Buffer.from('original'));
  await assert.rejects(localFileIO.createWriter(path), { code: 'EEXIST' });
  assert.equal(
    Buffer.from(await localFileIO.read(path)).toString(),
    'original',
  );
});

test(
  'an interrupted write removes an open Parquet file before publication',
  async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, schema, { formatVersion: 2 });
    const data = join(root, 'data');
    const controller = new AbortController();
    const reason = new Error('stop after staging two input buffers');
    async function* input() {
      yield* rows(200_000);
      assert.equal(
        (await readdir(data)).filter((name) => name.endsWith('.parquet'))
          .length,
        1,
      );
      controller.abort(reason);
    }
    await assert.rejects(
      empty.append(input(), { format: 'parquet', signal: controller.signal }),
      (error) => error === reason,
    );
    assert.deepEqual(await readdir(data), []);
    assert.equal(
      (await empty.refresh()).metadataLocation,
      empty.metadataLocation,
    );
  },
);
