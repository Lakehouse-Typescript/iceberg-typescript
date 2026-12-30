import assert from 'node:assert/strict';
import { mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { IcebergTable, LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { writeDeletionVectorPuffin } from '../../../dist/entrypoints/puffin.js';
import {
  checkedRangeReader, scanRangeOpeners,
} from '../../../dist/io/files/file-io.js';
import { withReadBudget } from '../../../dist/io/read/budget.js';
import { readVector, sharedPuffinReads } from '../../../dist/scan/deletes.js';
import {
  cachesLocalFiles,
  createTable,
  rows,
  schema,
} from '../range-failures-fixture.mjs';

test('reuses verified Puffin blobs and checks same-size replacements', async (
  t) => {
  const { table: original, file } = await createTable(t);
  const table = await original.deletePositions(
    [3n, 7n].map((position) => ({ path: file.path, position })),
  );
  const [
    {
      deletes: [{ file: vector }],
    },
  ] = await table.planFiles();
  assert.equal(vector.format, 'PUFFIN');
  assert.equal(vector.contentOffset, 4n);

  const openRange = scanRangeOpeners.get(localFileIO);
  const reads = [];
  let active = 0;
  scanRangeOpeners.set(localFileIO, async (path, ...args) => {
    const range = await openRange(path, ...args);
    if (path !== vector.path) {
      return range;
    }
    active++;
    return {
      ...range,
      read(offset, length, signal) {
        reads.push([offset, length]);
        return range.read(offset, length, signal);
      },
      async close() {
        await range.close();
        active--;
      },
    };
  });
  t.after(() => scanRangeOpeners.set(localFileIO, openRange));

  const scan = async () =>
    (await Array.fromAsync(table.scanColumns({ columns: ['id'] }))).flatMap(
      (batch) => batch.columns.id,
    );
  const expected = (first, second) =>
    rows.filter(({ id }) => id !== first && id !== second).map(({ id }) => id);
  const footerStart = Number(vector.contentOffset + vector.contentSize);
  const tailStart = Number(vector.fileSize) - 12;
  const vectorReads = [
    [0, 4],
    [tailStart, 12],
    [footerStart, tailStart - footerStart],
    [Number(vector.contentOffset), Number(vector.contentSize)],
  ];
  assert.deepEqual(await scan(), expected(3n, 7n));
  assert.deepEqual(await scan(), expected(3n, 7n));
  const initialReads = cachesLocalFiles
    ? vectorReads : [...vectorReads, ...vectorReads];
  assert.deepEqual(reads, initialReads);
  assert.equal(active, 0);

  const {
    bytes,
    blobs: [blob],
  } = writeDeletionVectorPuffin([{ path: file.path, positions: [5n, 9n] }]);
  assert.equal(BigInt(bytes.length), vector.fileSize);
  assert.equal(blob.length, vector.contentSize);
  assert.equal(blob.offset, vector.contentOffset);
  const path = fileURLToPath(vector.path);
  const replace = async () => {
    await writeFile(path + '.replacement', bytes);
    await rename(path + '.replacement', path);
  };
  await replace();
  assert.deepEqual(await scan(), expected(5n, 9n));
  assert.deepEqual(reads, [...initialReads, ...vectorReads]);
  bytes[Number(blob.offset + blob.length - 1n)] ^= 1;
  await replace();
  await assert.rejects(scan(), /Invalid deletion vector checksum/);
  assert.deepEqual(reads, [...initialReads, ...vectorReads, ...vectorReads]);
  assert.equal(active, 0);

  const large = Buffer.alloc(128 * 1024);
  await writeFile(path + '.replacement', large);
  await rename(path + '.replacement', path);
  await assert.rejects(
    readVector(localFileIO, {
      ...vector,
      fileSize: BigInt(large.length),
      contentSize: BigInt(large.length) - 4n,
    }),
    /Invalid Puffin file/,
  );
  assert.deepEqual(reads.slice(-2), [[0, 4], [large.length - 12, 12]]);
  assert.equal(active, 0);
});

test('enforces the footer limit after a standalone vector is cached', async (t) => {
  const { table: original, file } = await createTable(t);
  const table = await original.deletePositions([
    { path: file.path, position: 0n },
  ]);
  await Array.fromAsync(table.scan());
  await assert.rejects(
    Array.fromAsync(table.scan({ readLimits: { puffinFooterBytes: 40 } })),
    { icebergCode: 'DATA_SIZE_LIMIT', message: /Puffin footer size/ },
  );
});

test('rejects a v3 vector with the wrong file or row position', async (t) => {
  const { table: original, file } = await createTable(t);
  const table = await original.deletePositions([
    { path: file.path, position: 0n },
  ]);
  const [{ deletes: [{ file: vector }] }] = await table.planFiles();
  await readVector(localFileIO, vector);
  await assert.rejects(
    readVector(localFileIO, {
      ...vector, referencedDataFile: file.path + '.different',
    }),
    /Deletion vector references a different data file/,
  );

  const { bytes } = writeDeletionVectorPuffin([
    { path: file.path, positions: [file.recordCount] },
  ]);
  assert.equal(BigInt(bytes.length), vector.fileSize);
  await writeFile(fileURLToPath(vector.path), bytes);
  await assert.rejects(
    Array.fromAsync(table.scan()),
    /Deletion vector position out of range/,
  );
  await assert.rejects(
    table.deletePositions([{ path: file.path, position: 1n }]),
    /Deletion vector position out of range/,
  );
});

test(
  'shares a Puffin read per scan and checks later vectors only when needed',
  async (t) => {
    const { table: original, file: first } = await createTable(t);
    const more = rows.map((row) => ({
      ...row,
      id: row.id + BigInt(rows.length),
    }));
    const appended = await original.append(more);
    const second = (await appended.planFiles()).find(
      ({ file }) => file.path !== first.path,
    ).file;
    const table = await appended.deletePositions([
      { path: first.path, position: 3n },
      { path: second.path, position: 7n },
    ]);
    const vectors = (await table.planFiles()).map(
      ({ deletes: [{ file }] }) => file,
    );
    assert.equal(new Set(vectors.map((file) => file.path)).size, 1);
    assert.equal(new Set(vectors.map((file) => file.contentOffset)).size, 2);
    const [, last] = vectors;
    const openRange = scanRangeOpeners.get(localFileIO);
    let opened = 0;
    let closed = 0;
    scanRangeOpeners.set(localFileIO, async (path, ...args) => {
      const range = await openRange(path, ...args);
      if (path !== last.path) {
        return range;
      }
      opened++;
      return {
        ...range,
        async close() {
          closed++;
          await range.close();
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, openRange));
    const scan = async (options) =>
      (
        await Array.fromAsync(
          table.scanColumns({ columns: ['id'], ...options }),
        )
      ).flatMap((batch) => batch.columns.id);

    const expected = rows
      .filter((row) => row.id !== 3n)
      .concat(more.filter((row) => row.id !== 87n))
      .map((row) => row.id);
    assert.deepEqual(
      (await scan({ fileConcurrency: 2 })).sort((a, b) => Number(a - b)),
      expected,
    );
    assert.equal(opened, 1);
    assert.equal(closed, 1);

    const path = fileURLToPath(last.path);
    const bytes = await readFile(path);
    bytes[Number(last.contentOffset + last.contentSize - 1n)] ^= 1;
    await writeFile(path + '.replacement', bytes);
    await rename(path + '.replacement', path);
    assert.equal((await scan({ limit: 1 })).length, 1);
    await assert.rejects(scan(), /Invalid deletion vector checksum/);
    assert.equal(opened, 3);
    assert.equal(closed, 3);
  },
);

test(
  'shares one checked remote Puffin read and validates each requested blob',
  async (t) => {
    const { table: original, file: first } = await createTable(t);
    const more = rows.map((row) => ({
      ...row,
      id: row.id + BigInt(rows.length),
    }));
    const appended = await original.append(more);
    const second = (await appended.planFiles()).find(
      ({ file }) => file.path !== first.path,
    ).file;
    const table = await appended.deletePositions([
      { path: first.path, position: 3n },
      { path: second.path, position: 7n },
    ]);
    const tasks = await table.planFiles();
    const vectors = tasks.map(
      ({ deletes: [{ file }] }) => file,
    );
    assert.equal(new Set(vectors.map(({ path }) => path)).size, 1);
    const [firstVector, last] = vectors;
    const reads = [];
    const io = {
      read: (path, signal) => localFileIO.read(path, signal),
      readRange: checkedRangeReader(
        (path, offset, length, size, signal) => {
          if (path === last.path) {
            reads.push([offset, length, size]);
          }
          return localFileIO.readRange(path, offset, length, size, signal);
        },
      ),
    };
    const budgeted = withReadBudget(io, Number(last.fileSize) - 1);
    assert.equal(sharedPuffinReads(budgeted, tasks), undefined);
    await readVector(budgeted, firstVector);
    const footerStart = vectors.reduce((end, file) => {
      const blobEnd = file.contentOffset + file.contentSize;
      return blobEnd > end ? blobEnd : end;
    }, 0n);
    const tailStart = firstVector.fileSize - 12n;
    assert.deepEqual(reads, [
      [0n, 4, firstVector.fileSize],
      [tailStart, 12, firstVector.fileSize],
      [footerStart, Number(tailStart - footerStart), firstVector.fileSize],
      [firstVector.contentOffset, Number(firstVector.contentSize),
        firstVector.fileSize],
    ]);
    reads.length = 0;

    const remote = await IcebergTable.fromMetadata(table.metadataLocation, io);
    const scan = async (options) =>
      (
        await Array.fromAsync(
          remote.scanColumns({ columns: ['id'], ...options }),
        )
      ).flatMap((batch) => batch.columns.id);
    const expected = rows
      .filter((row) => row.id !== 3n)
      .concat(more.filter((row) => row.id !== 87n))
      .map((row) => row.id);
    assert.deepEqual(
      (await scan({ fileConcurrency: 2 })).sort((a, b) => Number(a - b)),
      expected,
    );
    const sharedRange = [0n, Number(last.fileSize), last.fileSize];
    assert.deepEqual(reads, [sharedRange]);

    const path = fileURLToPath(last.path);
    const bytes = await readFile(path);
    bytes[Number(last.contentOffset + last.contentSize - 1n)] ^= 1;
    await writeFile(path, bytes);
    assert.equal((await scan({ limit: 1, fileConcurrency: 1 })).length, 1);
    await assert.rejects(scan(), /Invalid deletion vector checksum/);
    assert.deepEqual(reads, [sharedRange, sharedRange, sharedRange]);
  },
);

test(
  'overlaps small remote Parquet reads with validated deletion vectors',
  { timeout: 10_000 },
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-delete-ahead-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await LocalTable.create(directory, {
      type: 'struct', 'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    }, { formatVersion: 3 });
    table = await table.append([{ id: 1 }, { id: 2 }]);
    table = await table.append([{ id: 3 }, { id: 4 }]);
    const files = (await table.planFiles()).map(({ file }) => file);
    table = await table.deletePositions(
      files.map(({ path }) => ({ path, position: 0n })),
    );
    const dataPaths = new Set(files.map(({ path }) => path));
    const requests = new Map();
    let dataStarted = Promise.withResolvers();
    let corrupt = false;
    let cancelled = 0;
    const remote = await IcebergTable.fromMetadata(table.metadataLocation, {
      read: (path, signal) => localFileIO.read(path, signal),
      readRange: checkedRangeReader(
        async (path, offset, length, size, signal) => {
          if (dataPaths.has(path)) {
            assert.equal(offset, 0n);
            assert.equal(BigInt(length), size);
            requests.set(path, (requests.get(path) ?? 0) + 1);
            if (requests.size === dataPaths.size) {
              dataStarted.resolve();
            }
            if (corrupt) {
              try {
                signal.throwIfAborted();
                await new Promise((_, reject) => signal.addEventListener(
                  'abort', () => reject(signal.reason), { once: true },
                ));
              } finally {
                cancelled++;
              }
            }
          }
          const bytes = await localFileIO.readRange(
            path, offset, length, size, signal,
          );
          if (path.endsWith('.puffin')) {
            await dataStarted.promise;
            if (corrupt) {
              bytes[0] ^= 0xff;
            }
          }
          return bytes;
        },
      ),
    });
    const scan = () => Array.fromAsync(remote.scan({ signal: t.signal }));
    const visible = (await scan()).map(({ id }) => id).sort((a, b) => a - b);
    assert.deepEqual(visible, [2, 4]);
    assert.deepEqual([...requests.values()], [1, 1]);

    corrupt = true;
    requests.clear();
    dataStarted = Promise.withResolvers();
    await assert.rejects(scan(), /Invalid Puffin file/);
    assert.equal(cancelled, 2);
  },
);

test(
  'reuses local Parquet position indexes and validates each delete file on later scans',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-delete-cache-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await (
      await LocalTable.create(directory, schema, {
        formatVersion: 2,
        properties: {
          'write.delete.format.default': 'parquet',
        },
      })
    ).append(rows);
    const [{ file }] = await table.planFiles();
    for (const position of [3n, 7n]) {
      table = await table.deletePositions([{ path: file.path, position }]);
    }
    const [{ deletes }] = await table.planFiles();
    const paths = new Set(deletes.map(({ file }) => file.path));
    assert.equal(paths.size, 2);

    const openRange = scanRangeOpeners.get(localFileIO);
    const opened = new Map();
    const active = new Set();
    const reads = new Set();
    scanRangeOpeners.set(localFileIO, async (path, ...args) => {
      const range = await openRange(path, ...args);
      if (!paths.has(path)) {
        return range;
      }
      opened.set(path, (opened.get(path) ?? 0) + 1);
      active.add(range);
      return {
        ...range,
        read(...args) {
          reads.add(path);
          return range.read(...args);
        },
        async close() {
          await range.close();
          assert.ok(active.delete(range));
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, openRange));

    const expected = rows
      .filter(({ id }) => id !== 3n && id !== 7n)
      .map(({ id }) => id);
    const scan = async () =>
      (
        await Array.fromAsync(
          table.scanColumns({ columns: ['id'], fileConcurrency: 2 }),
        )
      ).flatMap((batch) => batch.columns.id);
    assert.deepEqual(await scan(), expected);
    assert.deepEqual(reads, paths);
    assert.equal(active.size, 0);
    reads.clear();
    assert.deepEqual(await scan(), expected);
    assert.equal(await table.countRows(), BigInt(expected.length));
    assert.deepEqual(reads, cachesLocalFiles ? new Set() : paths);
    assert.deepEqual([...opened.values()], [3, 3]);
    assert.equal(active.size, 0);

    const [{ file: deletion }] = deletes;
    const original = Buffer.from(await localFileIO.read(deletion.path));
    const corrupt = Buffer.from(original);
    corrupt.write('BAD!');
    const replaced = new URL(deletion.path);
    const replacement = new URL(`${deletion.path}.replacement`);
    await writeFile(replacement, corrupt);
    await rename(replacement, replaced);
    await assert.rejects(scan(), /Invalid Parquet file header/);
    assert.equal(active.size, 0);
    await rm(replaced);
    await assert.rejects(scan(), { code: 'ENOENT' });
    assert.equal(active.size, 0);
    await writeFile(replaced, original);
    assert.deepEqual(await scan(), expected);
    assert.equal(active.size, 0);
  },
);

test(
  'revalidates the delete file before reusing an exact position-delete count',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-delete-count-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await (
      await LocalTable.create(directory, schema, {
        formatVersion: 2,
        properties: {
          'write.delete.format.default': 'parquet',
        },
      })
    ).append(rows);
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions(
      [3n, 7n].map((position) => ({ path: file.path, position })),
    );
    const [{ deletes }] = await table.planFiles();
    assert.equal(deletes.length, 1);
    const [{ file: deletion }] = deletes;
    const expected = BigInt(rows.length - 2);
    assert.equal(await table.countRows(), expected);
    assert.equal(await table.countRows(), expected);
    await assert.rejects(table.countRows({
      readLimits: { parquetPageValues: 1 },
    }), {
      icebergCode: 'DATA_SIZE_LIMIT',
      message: /Parquet page value count limit exceeded/,
    });

    const original = Buffer.from(await localFileIO.read(deletion.path));
    const corrupt = Buffer.from(original);
    corrupt.write('BAD!');
    const path = new URL(deletion.path);
    const replacement = new URL(`${deletion.path}.replacement`);
    await writeFile(replacement, corrupt);
    await rename(replacement, path);
    await assert.rejects(table.countRows(), /Invalid Parquet file header/);
    await writeFile(replacement, original);
    await rename(replacement, path);
    assert.equal(await table.countRows(), expected);
  },
);
