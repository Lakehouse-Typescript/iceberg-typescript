import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  IcebergTable,
  RestCatalog,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { localFileIO } from 'iceberg-typescript/storage';
import { checkedRangeReader } from '../../dist/io/files/file-io.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'text', type: 'string', required: true },
  ],
};
const row = (id) => ({ id, text: String(id) });

async function tableFor(t, formatVersion, properties = {}) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-scan-limit-'));
  t.after(() => rm(path, { force: true, recursive: true }));
  return LocalTable.create(path, schema, {
    formatVersion,
    properties: {
      'write.parquet.page-row-limit': '2',
      ...properties,
    },
  });
}

for (const formatVersion of [1, 2, 3]) {
  test(`limits visible row, column and Arrow scans in v${formatVersion}`,
    async (t) => {
    let table = await tableFor(t, formatVersion);
    table = await table.append(Array.from({ length: 20 }, (_, id) => row(id)));
    if (formatVersion > 1) {
      const [task] = await table.planFiles();
      table = await table.deletePositions([
        { path: task.file.path, position: 3n },
      ]);
      table = await table.deleteEqual(['id'], [{ id: 6 }]);
    }
    const filter = {
      where: { op: 'gte', column: 'id', value: 3 },
      columns: ['id'],
    };
    const expected = (await Array.fromAsync(table.scan(filter))).slice(0, 5);
    const limited = {
      ...filter,
      limit: formatVersion === 3 ? 5n : 5,
      batchSize: 3,
      fileConcurrency: 3,
      rowGroupConcurrency: 3,
    };
    assert.deepEqual(await Array.fromAsync(table.scan(limited)), expected);
    if (formatVersion === 3) {
      const max = (1n << 63n) - 1n;
      const all = await Array.fromAsync(table.scan(filter));
      assert.deepEqual(
        await Array.fromAsync(table.scan({ ...filter, limit: max })), all,
      );
      await assert.rejects(table.scan({ ...filter, limit: max + 1n }).next(), {
        icebergCode: 'INVALID_ARGUMENT',
      });
    }
    assert.deepEqual(await Array.fromAsync(table.scanRowBatches(limited)), [
      expected.slice(0, 3),
      expected.slice(3),
    ]);
    const columns = await Array.fromAsync(table.scanColumns(limited));
    assert.deepEqual(
      columns.map((batch) => batch.rowCount),
      [3, 2],
    );
    assert.deepEqual(
      columns.flatMap((batch) => batch.columns.id),
      expected.map(({ id }) => id),
    );
    const arrow = await Array.fromAsync(scanArrow(table, limited));
    assert.deepEqual(
      arrow.map((batch) => batch.numRows),
      [3, 2],
    );
    assert.deepEqual(
      arrow.flatMap((batch) => [...batch.getChild('id')]),
      expected.map(({ id }) => id),
    );
    const callback = { ...limited, filter: ({ id }) => id % 2 === 0 };
    const matching = (
      await Array.fromAsync(table.scan({ ...callback, limit: undefined }))
    ).slice(0, 5);
    const withCallback = await Array.fromAsync(table.scanColumns(callback));
    assert.deepEqual(
      withCallback.flatMap((batch) => batch.columns.id),
      matching.map(({ id }) => id),
    );
  });
}

test('validates filters on an empty table without opening files', async (t) => {
  const table = await tableFor(t, 2);
  const reader = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(table.metadata),
    table.metadataLocation,
    {
      async read() {
        assert.fail('read a file for an empty table');
      },
    },
  );
  const invalid = { where: { op: 'eq', column: 'missing', value: 3 } };
  const valid = { where: { op: 'eq', column: 'id', value: 3 } };
  for (const plan of [
    (options) => reader.planFiles(options),
    (options) => reader.planTasks(options),
    (options) => reader.planAppendFiles(options),
    (options) => Array.fromAsync(reader.iterateTaskGroups(options)),
  ]) {
    await assert.rejects(plan(invalid), /Unknown filter column missing/);
    assert.deepEqual(await plan(valid), []);
  }
  for (const scan of [
    (options) => reader.scan(options),
    (options) => reader.scanRowBatches(options),
    (options) => reader.scanColumns(options),
    (options) => reader.scanAppends(options),
  ]) {
    await assert.rejects(
      Array.fromAsync(scan(invalid)),
      /Unknown filter column missing/,
    );
    assert.deepEqual(await Array.fromAsync(scan(valid)), []);
  }
  await assert.rejects(
    Array.fromAsync(scanArrow(reader, invalid)),
    /Unknown filter column missing/,
  );
  assert.deepEqual(
    (await Array.fromAsync(scanArrow(reader, valid))).map(
      (batch) => batch.numRows,
    ),
    [0],
  );
  await assert.rejects(
    reader.countRows(invalid),
    /Unknown filter column missing/,
  );
  assert.equal(await reader.countRows(valid), 0n);
  assert.deepEqual(
    await Array.fromAsync(reader.scan({ ...invalid, limit: 0 })),
    [],
  );
});

test('a limited scan stops planning after the first needed manifest',
  async (t) => {
    let table = await tableFor(t, 2, {
      'commit.manifest-merge.enabled': 'false',
    });
    for (const id of [1, 2, 3]) {
      table = await table.append([row(id)]);
    }
    const expected = (await Array.fromAsync(table.scan({ limit: 1 })))[0];
    const manifests = [];
    const reader = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata), table.metadataLocation,
      {
        read(path, signal) {
          if (path.endsWith('.avro') && !path.includes('/snap-')) {
            manifests.push(path);
          }
          return localFileIO.read(path, signal);
        },
      },
    );
    assert.deepEqual(await Array.fromAsync(reader.scan({ limit: 1 })), [
      expected,
    ]);
    assert.equal(manifests.length, 1);
    manifests.length = 0;
    assert.equal((await Array.fromAsync(reader.scan())).length, 3);
    assert.equal(manifests.length, 3);
  },
);

test('unbounded remote scans read small Parquet files ahead in order',
  async (t) => {
    const initial = await tableFor(t, 2);
    const rows = Array.from({ length: 12 }, (_, id) => row(id));
    const table = await initial.append(rows, { maxRowsPerFile: 1 });
    const expected = await Array.fromAsync(table.scan({ columns: ['id'] }));
    const reads = new Set();
    const reader = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata), table.metadataLocation,
      {
        read: localFileIO.read,
        readRange: checkedRangeReader((path, offset, length, size, signal) => {
          assert.equal(offset, 0n);
          assert.equal(BigInt(length), size);
          reads.add(path);
          return localFileIO.readRange(path, offset, length, size, signal);
        }),
      },
    );
    const actual = [];
    for await (const value of reader.scan({ columns: ['id'] })) {
      if (!actual.length) {
        assert.equal(reads.size, rows.length);
      }
      actual.push(value);
    }
    assert.deepEqual(actual, expected);
  },
);

test('remote Arrow scans validate options before reading manifests', async (t) => {
  const initial = await tableFor(t, 2);
  const table = await initial.append([row(1)]);
  const reads = [];
  const reader = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(table.metadata), table.metadataLocation,
    {
      read(path, signal) {
        reads.push(path);
        return localFileIO.read(path, signal);
      },
      readRange: checkedRangeReader(localFileIO.readRange),
    },
  );
  for (const [options, error] of [
    [{ columns: ['missing'] }, /Unknown column/],
    [{ where: { op: 'eq', column: 'missing', value: 1 } },
      /Unknown filter column/],
    [{ batchSize: 0 }, /batchSize must be/],
    [{ limit: -1 }, /limit must be/],
  ]) {
    await assert.rejects(scanArrow(reader, options).next(), error);
  }
  const [empty] = await Array.fromAsync(scanArrow(reader, { limit: 0n }));
  assert.equal(empty.numRows, 0);
  assert.deepEqual(reads, []);

  const [batch] = await Array.fromAsync(scanArrow(reader, { columns: ['id'] }));
  assert.deepEqual([...batch.getChild('id')], [1]);
  const manifestList = table.metadata.snapshots.at(-1)['manifest-list'];
  assert.equal(reads.filter((path) => path === manifestList).length, 1);
});

test('scans with a small limit open only the files they need', async (t) => {
  let table = await tableFor(t, 2);
  table = await table.append([1, 2, 3, 4, 5].map(row), { maxRowsPerFile: 1 });
  const paths = new Set(
    (await table.planFiles()).map((task) => task.file.path),
  );
  const reads = [];
  const io = {
    read(path, signal) {
      reads.push(path);
      return localFileIO.read(path, signal);
    },
  };
  const metadata = stringifyIcebergJson(table.metadata);
  const reader = IcebergTable.fromMetadataJson(
    metadata,
    table.metadataLocation,
    io,
  );
  const options = { limit: 1, fileConcurrency: 8, rowGroupConcurrency: 8 };
  for (const open of [
    () => reader.scan(options),
    () => reader.scanRowBatches(options),
    () => reader.scanColumns(options),
    () => reader.scanAppends(options),
  ]) {
    reads.length = 0;
    const result = await Array.fromAsync(open());
    assert.equal(result.length, 1);
    assert.equal(reads.filter((path) => paths.has(path)).length, 1);
  }
  reads.length = 0;
  assert.deepEqual(await Array.fromAsync(reader.scan({ limit: 0 })), []);
  assert.deepEqual(await Array.fromAsync(reader.scan({ limit: 0n })), []);
  assert.deepEqual(reads, []);
  await assert.rejects(
    reader.scan({ limit: -1 }).next(),
    /limit must be a non-negative safe integer/,
  );

  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    fileIO: () => io,
    async fetch(url) {
      return new Response(
        url.pathname === '/v1/config'
          ? '{}'
          : stringifyIcebergJson({
              metadata: table.metadata,
              'metadata-location': table.metadataLocation,
            }),
      );
    },
  });
  const id = { namespace: ['default'], name: 'table' };
  reads.length = 0;
  const [first] = await Array.fromAsync(catalog.scanColumns(id, options));
  assert.equal(first.rowCount, 1);
  assert.equal(reads.filter((path) => paths.has(path)).length, 1);
  reads.length = 0;
  assert.deepEqual(await Array.fromAsync(catalog.scan(id, { limit: 0 })), []);
  assert.deepEqual(reads, []);
});
