import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { createMetadata } from '../../dist/index.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { prepareFileAppend } from '../../dist/write/append/file-import.js';
import { paths, row, schema } from './append-files-fixture.mjs';

const table = createMetadata('s3://bucket/table', schema, { formatVersion: 3 });
const bytes = encodeParquet(schema, [row(1, 'west')]);
const files = Array.from({ length: 11 }, (_, index) => ({
  path: `s3://bucket/${index}.parquet`,
  format: 'PARQUET',
  fileSize: BigInt(bytes.length),
  recordCount: 1n,
  specId: 0,
  partition: {},
}));

for (const fileConcurrency of [undefined, 1, 3]) {
  test(`v3 import bounds each pass at ${fileConcurrency ?? 8} files`,
    async () => {
      const active = [0, 0, 0];
      const peak = [0, 0, 0];
      const reads = new Map();
      async function track(pass, path) {
        active[pass]++;
        peak[pass] = Math.max(peak[pass], active[pass]);
        await setImmediate();
        if (path === files[0].path) {
          await setImmediate();
        }
        active[pass]--;
      }
      const io = {
        async size(path) {
          await track(0, path);
          return BigInt(bytes.length);
        },
        async read(path) {
          const pass = (reads.get(path) ?? 0) + 1;
          reads.set(path, pass);
          await track(pass, path);
          return bytes;
        },
      };
      const result = await prepareFileAppend(
        io, table, undefined, files, { fileConcurrency },
      );
      assert.deepEqual(peak, Array(3).fill(fileConcurrency ?? 8));
      assert.deepEqual([...reads.values()], Array(files.length).fill(2));
      const expected = files.map((file) => file.path);
      assert.deepEqual(result.additions.map((file) => file.path), expected);
      assert.deepEqual(
        result.groups[0].files.map((file) => file.path), expected,
      );
    });
}

test('invalid import limits fail before storage reads', async () => {
  const io = { async read() { assert.fail('unexpected read'); } };
  for (const fileConcurrency of [0, -1, 1.5, Infinity, 2 ** 53]) {
    await assert.rejects(
      prepareFileAppend(io, table, undefined, files, { fileConcurrency }),
      { icebergCode: 'INVALID_ARGUMENT', message: /fileConcurrency/ },
    );
  }
});

for (const cause of ['size mismatch', 'caller cancellation']) {
  test(`import stops and drains active checks on ${cause}`, async () => {
    const controller = new AbortController();
    const reason = new Error('stop import');
    const started = [];
    let drained = false;
    const io = {
      async size(path, signal) {
        started.push(path);
        if (path === files[0].path) {
          await setImmediate();
          if (cause === 'caller cancellation') {
            controller.abort(reason);
          }
          return 0n;
        }
        await new Promise((resolve) => {
          signal.addEventListener('abort', resolve, { once: true });
        });
        await setImmediate();
        drained = true;
        signal.throwIfAborted();
      },
      async read() { assert.fail('unexpected read'); },
    };
    await assert.rejects(
      prepareFileAppend(io, table, undefined, files, {
        fileConcurrency: 2, signal: controller.signal,
      }),
      cause === 'caller cancellation'
        ? (error) => error === reason
        : { icebergCode: 'CORRUPT_DATA', message: /Unexpected length/ },
    );
    assert.deepEqual(started, [files[0].path, files[1].path]);
    assert.equal(drained, true);
  });
}

test('parallel imports publish one snapshot only after every file passes',
  async (t) => {
    const { root, table: location } = await paths(t);
    const initial = await LocalTable.create(location, schema, {
      formatVersion: 3,
    });
    const data = await Promise.all([0, 1, 2].map(async (id) => {
      const path = join(root, `${id}.parquet`);
      await writeFile(path, encodeParquet(schema, [row(id, 'west')]));
      return initial.describeDataFile(path);
    }));
    const options = { fileConcurrency: 2 };
    const invalid = data.map((file, i) =>
      i === 1 ? { ...file, recordCount: 2n } : file,
    );
    await assert.rejects(
      initial.appendFiles(invalid, options), /Unexpected row count/,
    );
    assert.equal((await initial.refresh()).metadataLocation,
      initial.metadataLocation);
    const updated = await initial.appendFiles(data, options);
    assert.equal(updated.metadata.snapshots.length, 1);
    const rows = await Array.fromAsync(updated.scan({ lineage: true }));
    assert.deepEqual(rows.map((r) => [r.id, r._row_id]),
      [[0n, 0n], [1n, 1n], [2n, 2n]]);
  });
