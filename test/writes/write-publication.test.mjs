import assert from 'node:assert/strict';
import { readFile, rm } from 'node:fs/promises';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { directory, files, rows, schema } from './write-control-fixture.mjs';

test(
  'local Parquet array appends overlap writes and settle them before publication or cleanup',
  { timeout: 30_000 },
  async (t) => {
    const path = await directory(t);
    const table = await LocalTable.create(path, schema, { formatVersion: 3 });
    const original = await files(path);
    const write = localFileIO.write;
    t.after(() => {
      localFileIO.write = write;
    });
    const failure = new Error('first staged file failed');
    const input = [...rows, { id: 3n }, { id: 4n }, { id: 5n }];

    for (const fail of [true, false]) {
      const first = Promise.withResolvers();
      const remaining = Promise.withResolvers();
      const overlap = Promise.withResolvers();
      let writes = 0;
      localFileIO.write = async (location, bytes, signal) => {
        if (location.endsWith('.parquet')) {
          if (writes++ === 0) {
            await first.promise;
            if (fail) {
              throw failure;
            }
          } else {
            if (writes === 4) {
              overlap.resolve();
            }
            await remaining.promise;
          }
        }
        return write(location, bytes, signal);
      };
      const append = table.append(input, { maxRowsPerFile: 1 });
      let settled = false;
      const settle = () => {
        settled = true;
      };
      void append.then(settle, settle);
      const result = fail
        ? assert.rejects(append, (error) => error === failure)
        : append;
      try {
        await overlap.promise;
        assert.equal(
          (await table.refresh()).metadataLocation,
          table.metadataLocation,
        );
        assert.equal(writes, 4);
        first.resolve();
        assert.equal(
          (await table.refresh()).metadataLocation,
          table.metadataLocation,
        );
        assert.equal(settled, false);
      } finally {
        first.resolve();
        remaining.resolve();
      }
      await result;
      if (fail) {
        assert.deepEqual(await files(path), original);
      } else {
        const committed = await append;
        const entries = await Array.fromAsync(
          committed.scan({ lineage: true }),
        );
        assert.deepEqual(
          entries.map(({ id, _row_id: rowId }) => [id, rowId]),
          [
            [1n, 0n],
            [2n, 1n],
            [3n, 2n],
            [4n, 3n],
            [5n, 4n],
          ],
        );
      }
    }
  },
);

test(
  'append stages its snapshot while the data write is pending and waits before publication',
  { timeout: 5000 },
  async (t) => {
    const path = await directory(t);
    const table = await LocalTable.create(path, schema, { formatVersion: 3 });
    const original = await files(path);
    const write = localFileIO.write;
    t.after(() => {
      localFileIO.write = write;
    });

    for (const collision of [true, false]) {
      const release = Promise.withResolvers();
      const snapshotWritten = Promise.withResolvers();
      const marker = Buffer.from('pre-existing data');
      let conflictingPath;
      let snapshots = 0;
      localFileIO.write = async (location, bytes, signal) => {
        if (location.endsWith('.parquet')) {
          if (collision) {
            await write(location, marker, signal);
            conflictingPath = fileURLToPath(location);
          }
          await release.promise;
        }
        await write(location, bytes, signal);
        if (location.endsWith('.avro') && ++snapshots === 2) {
          snapshotWritten.resolve();
        }
      };

      const append = table.append([rows[0]]);
      const result = collision
        ? assert.rejects(append, { code: 'EEXIST' })
        : append;
      try {
        await snapshotWritten.promise;
        assert.equal(
          (await table.refresh()).metadataLocation,
          table.metadataLocation,
        );
      } finally {
        release.resolve();
      }
      const committed = await result;
      if (collision) {
        assert.equal(
          (await table.refresh()).metadataLocation,
          table.metadataLocation,
        );
        assert.deepEqual(
          await files(path),
          [...original, conflictingPath].sort(),
        );
        assert.deepEqual(await readFile(conflictingPath), marker);
        await rm(conflictingPath);
      } else {
        assert.deepEqual(await Array.fromAsync(committed.scan()), [rows[0]]);
      }
    }
  },
);
