import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { encodeOrc } from '../../dist/orc/write/index.js';
import { writeDeletionVectorPuffin }
  from '../../dist/entrypoints/puffin.js';
import { encodeManifestEntries }
  from '../../dist/manifests/avro/write-entries.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { readManifestList } from '../../dist/entrypoints/manifests.js';
import { loadManifest } from '../../dist/manifests/read-manifest.js';
import { loadSnapshotManifests }
  from '../../dist/manifests/snapshot-manifests.js';
import { encodeSingleValue } from '../../dist/metrics/index.js';
import {
  fileMetricsRepairSnapshot,
  planFileMetricsRepair,
}
  from '../../dist/maintenance/files/repair-metrics.js';
import { positionSchema } from '../../dist/scan/deletes.js';
import { EntryStatus, FileContent } from '../../dist/manifests/index.js';
import { create, current, ids, schema, values }
  from '../v4/snapshot-fixture.mjs';

for (const version of [1, 2, 3, 4]) {
  test(`v${version} previews and repairs file metrics while retaining data`,
    async (t) => {
      let table = await create(t, version);
      const location = new URL(table.metadata.location + '/data.parquet');
      const original = encodeParquet(schema, values([5, 6, 7, 8, 9, 10, 11]));
      await writeFile(location, original);
      table = await table.appendFiles([{
        path: location.href,
        format: 'PARQUET',
        recordCount: 7n,
        fileSize: BigInt(original.length),
        lowerBounds: new Map([[1, encodeSingleValue('int', -42)]]),
      }], { trustFileMetadata: true });
      const repairedData = encodeParquet(schema, values([5, 6, 7]));
      await writeFile(location, repairedData);
      const before = current(table)['snapshot-id'];
      const metadata = new URL('metadata/', table.metadata.location + '/');
      const previousFiles = (await readdir(metadata)).sort();
      const options = { repairColumnMetrics: true, expectedSnapshotId: before };
      const preview = await table.repairFileMetrics(options);
      assert.equal(preview.dryRun, true);
      assert.equal(preview.table, table);
      assert.deepEqual((await readdir(metadata)).sort(), previousFiles);
      assert.equal(preview.entries.length, 1);
      assert.equal(preview.manifests.length, 1);
      assert.equal(preview.entries[0].path, location.href);
      for (const metric of ['recordCount', 'fileSize', 'lowerBounds']) {
        assert.ok(preview.entries[0].fields.includes(metric), metric);
      }
      assert.deepEqual(preview.skipped, []);
      const applied = await table.repairFileMetrics({
        ...options, dryRun: false,
      });
      assert.equal(applied.dryRun, false);
      assert.deepEqual(applied.entries, preview.entries);
      assert.notEqual(current(applied.table)['snapshot-id'], before);
      const [{ file }] = await applied.table.planFiles();
      assert.equal(file.path, location.href);
      assert.equal(file.recordCount, 3n);
      assert.equal(file.fileSize, BigInt(repairedData.length));
      assert.deepEqual(
        Buffer.from(file.lowerBounds.get(1)), encodeSingleValue('int', 5),
      );
      assert.deepEqual(await ids(applied.table), [5, 6, 7]);
      assert.equal(current(applied.table).summary['total-records'], '3');
      assert.deepEqual((await applied.table.repairFileMetrics({
        repairColumnMetrics: true,
      })).entries, []);
    },
  );
}

test('returns an empty report without a snapshot and checks expected ids',
  async (t) => {
    let table = await create(t, 2);
    const empty = await table.repairFileMetrics();
    assert.equal(empty.snapshotId, null);
    assert.deepEqual(empty.entries, []);
    assert.deepEqual(empty.manifests, []);

    const location = new URL('data.parquet', table.metadata.location + '/');
    const bytes = encodeParquet(schema, values([1]));
    await writeFile(location, bytes);
    table = await table.appendFiles([{
      path: location.href,
      format: 'PARQUET',
      recordCount: 1n,
      fileSize: BigInt(bytes.length),
    }], { trustFileMetadata: true });
    const snapshot = fileMetricsRepairSnapshot(table.metadata, {});
    assert.equal(snapshot?.['snapshot-id'], current(table)['snapshot-id']);
    assert.throws(() => fileMetricsRepairSnapshot(table.metadata, {
      expectedSnapshotId: current(table)['snapshot-id'] + 1n,
    }), { message: 'File metrics repair snapshot changed' });
  },
);

test('inherits imported entry snapshot IDs from its manifest descriptor',
  async (t) => {
    let table = await create(t, 2);
    const dataPath = new URL(
      'data/null-origin.parquet', table.metadata.location + '/',
    );
    await mkdir(new URL('data/', table.metadata.location + '/'));
    const bytes = encodeParquet(schema, values([1, 2]));
    await writeFile(dataPath, bytes);
    const manifestPath = new URL(
      'manifest.avro', table.metadata.location + '/',
    );
    const manifest = encodeManifestEntries(
      {
        version: 2,
        schema,
        spec: { 'spec-id': 0, fields: [] },
        content: FileContent.Data,
      },
      [{
        status: EntryStatus.Added,
        snapshotId: null,
        dataSequenceNumber: null,
        fileSequenceNumber: null,
        file: {
          content: FileContent.Data,
          format: 'PARQUET',
          path: dataPath.href,
          partition: {},
          recordCount: 2n,
          fileSize: BigInt(bytes.length),
        },
      }],
      new Map(),
    );
    await writeFile(manifestPath, manifest);
    table = await table.appendManifests([manifestPath.href]);
    const [descriptor] = await loadSnapshotManifests(
      localFileIO, current(table), table.metadata,
    );
    const loaded = await loadManifest(
      localFileIO,
      descriptor,
      table.metadata['partition-specs'][0],
      table.metadata,
    );
    assert.equal(typeof loaded.entries[0].snapshotId, 'bigint');
    await writeFile(dataPath, encodeParquet(schema, values([1])));

    const result = await table.repairFileMetrics();

    assert.deepEqual(result.entries[0].fields, ['fileSize', 'recordCount']);
    assert.deepEqual(result.skipped, []);
  },
);

test('falls back to the manifest schema after its creating snapshot expires',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append(values([1]));
    const [older] = await table.planFiles();
    table = await table.append(values([2]));
    table = await table.expireSnapshots({
      olderThan: Date.now() + 1_000,
    });
    assert.equal(table.metadata.snapshots.length, 1);
    await writeFile(
      new URL(older.file.path), encodeParquet(schema, values([1, 3])),
    );

    const result = await table.repairFileMetrics();

    assert.ok(result.entries.some(({ path, fields }) =>
      path === older.file.path && fields.includes('recordCount')),
    );
    assert.deepEqual(result.skipped, []);
  },
);

test('rejects a current snapshot manifest with a missing partition spec',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append(values([1]));
    const metadata = structuredClone(table.metadata);
    metadata['partition-specs'] = [];

    await assert.rejects(
      planFileMetricsRepair(localFileIO, metadata, current(table), {}),
      /Missing partition spec 0/,
    );
  },
);

test('reports unreadable files without attempting a repair', async (t) => {
  let table = await create(t, 2);
  const missing = new URL('missing.parquet', table.metadata.location + '/');
  const empty = new URL('empty.parquet', table.metadata.location + '/');
  const original = encodeParquet(schema, values([1]));
  await writeFile(missing, original);
  await writeFile(empty, original);
  table = await table.appendFiles([
    {
      path: missing.href,
      format: 'PARQUET',
      recordCount: 1n,
      fileSize: BigInt(original.length),
    },
    {
      path: empty.href,
      format: 'PARQUET',
      recordCount: 1n,
      fileSize: BigInt(original.length),
    },
  ], { trustFileMetadata: true });
  await writeFile(missing, Buffer.from('invalid parquet'));
  await writeFile(empty, Buffer.alloc(0));
  const result = await table.repairFileMetrics();
  assert.deepEqual(result.entries, []);
  assert.deepEqual(
    result.skipped.map(({ path }) => path).sort(),
    [empty.href, missing.href].sort(),
  );
  assert.ok(result.skipped.every(({ reason }) => reason === 'unreadable'));
});

test('propagates aborts between manifest loading and metric reads', async (t) => {
  for (const abortAt of ['manifest', 'data']) {
    let table = await create(t, 2);
    table = await table.append(values([1]));
    const snapshot = current(table);
    const [manifest] = readManifestList(
      await localFileIO.read(snapshot['manifest-list']),
    );
    const [{ file }] = await table.planFiles();
    const controller = new AbortController();
    const io = {
      async read(path, signal) {
        if (abortAt === 'data' && path === file.path) {
          controller.abort();
          return Buffer.from('invalid parquet');
        }
        const bytes = await localFileIO.read(path, signal);
        if (abortAt === 'manifest' && path === manifest.path) {
          controller.abort();
        }
        return bytes;
      },
    };
    await assert.rejects(
      planFileMetricsRepair(io, table.metadata, snapshot, {
        repairColumnMetrics: true,
        signal: controller.signal,
      }),
      { name: 'AbortError' },
      abortAt,
    );
  }
});

test('skips v4 repairs that would extend allocated row ids', async (t) => {
  let table = await create(t, 4);
  const location = new URL('data.parquet', table.metadata.location + '/');
  const original = encodeParquet(schema, values([1, 2]));
  await writeFile(location, original);
  table = await table.appendFiles([{
    path: location.href,
    format: 'PARQUET',
    recordCount: 2n,
    fileSize: BigInt(original.length),
  }], { trustFileMetadata: true });
  await writeFile(location, encodeParquet(schema, values([1, 2, 3])));

  const result = await table.repairFileMetrics();
  assert.equal(result.table, table);
  assert.deepEqual(result.entries, []);
  assert.deepEqual(result.skipped, [{
    path: location.href,
    reason: 'row-id-allocation',
  }]);
});

test('repairs file size and row count without collecting column metrics',
  async (t) => {
    let table = await create(t, 2);
    const location = new URL('data.parquet', table.metadata.location + '/');
    const original = encodeParquet(schema, values([1, 2]));
    await writeFile(location, original);
    table = await table.appendFiles([{
      path: location.href,
      format: 'PARQUET',
      recordCount: 2n,
      fileSize: BigInt(original.length),
    }], { trustFileMetadata: true });
    const repairedData = encodeParquet(schema, values([1]));
    await writeFile(location, repairedData);

    const result = await table.repairFileMetrics({
      repairColumnMetrics: false,
    });
    assert.deepEqual(result.entries[0].fields, ['fileSize', 'recordCount']);
    assert.deepEqual(result.skipped, []);
  },
);

test('repairs a position delete file without changing its commit sequence',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append(values([1, 2, 3]));
    const [{ file: data }] = await table.planFiles();
    table = await table.deletePositions([{ path: data.path, position: 0n }]);
    const [original] = (await table.planFiles())[0].deletes;
    const bytes = encodeParquet(positionSchema, [
      { file_path: data.path, pos: 0n },
      { file_path: data.path, pos: 1n },
    ]);
    await writeFile(new URL(original.file.path), bytes);
    const { table: fixed, entries } = await table.repairFileMetrics({
      repairColumnMetrics: true,
      dryRun: false,
    });
    assert.equal(entries.length, 1);
    assert.equal(entries[0].path, original.file.path);
    const [updated] = (await fixed.planFiles())[0].deletes;
    assert.equal(updated.file.recordCount, 2n);
    assert.equal(updated.file.fileSize, BigInt(bytes.length));
    assert.equal(updated.dataSequenceNumber, original.dataSequenceNumber);
    assert.equal(current(fixed).summary['total-position-deletes'], '2');
    assert.deepEqual(await ids(fixed), [3]);
  },
);

test('repairs position bounds while retaining a single data-file range',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append(values([1, 2]));
    const [{ file: data }] = await table.planFiles();
    table = await table.deletePositions([{ path: data.path, position: 0n }]);
    const [original] = (await table.planFiles())[0].deletes;
    const bytes = encodeParquet(positionSchema, [
      { file_path: data.path, pos: 1n },
    ]);
    await writeFile(new URL(original.file.path), bytes);

    const result = await table.repairFileMetrics({ repairColumnMetrics: true });

    assert.deepEqual(result.entries[0].fields, ['lowerBounds', 'upperBounds']);
    assert.deepEqual(result.skipped, []);
  },
);

test('clears position bounds when one delete file spans data files', async (t) => {
  let table = await create(t, 2);
  table = await table.append(values([1]), { maxRowsPerFile: 1 });
  table = await table.append(values([2]), { maxRowsPerFile: 1 });
  const files = (await table.planFiles()).map(({ file }) => file)
    .toSorted((left, right) => left.path.localeCompare(right.path));
  const path = new URL(
    'data/multi-delete.parquet', table.metadata.location + '/',
  );
  const bytes = encodeParquet(
    positionSchema,
    files.map((file) => ({ file_path: file.path, pos: 0n })),
  );
  await writeFile(path, bytes);
  table = await table.rowDelta({
    addDeleteFiles: [{
      path: path.href,
      format: 'PARQUET',
      content: FileContent.PositionDeletes,
      fileSize: BigInt(bytes.length),
      recordCount: 2n,
      partition: {},
    }],
    trustFileMetadata: true,
  });

  const result = await table.repairFileMetrics({ repairColumnMetrics: true });

  assert.equal(result.entries.length, 1);
  assert.deepEqual(result.entries[0].fields, ['columnSizes']);
  assert.deepEqual(result.skipped, []);
});

test('repairs metrics through a size and range capable FileIO', async (t) => {
  let table = await create(t, 2);
  const location = new URL('data.parquet', table.metadata.location + '/');
  const original = encodeParquet(schema, values([1, 2]));
  await writeFile(location, original);
  table = await table.appendFiles([{
    path: location.href,
    format: 'PARQUET',
    recordCount: 2n,
    fileSize: BigInt(original.length),
    valueCounts: new Map([[1, 99n]]),
  }], { trustFileMetadata: true });
  const read = localFileIO.read.bind(localFileIO);
  const ios = [
    { read },
    {
      read,
      readRange: localFileIO.readRange.bind(localFileIO),
      size: localFileIO.size.bind(localFileIO),
    },
  ];
  for (const io of ios) {
    const result = await planFileMetricsRepair(
      io,
      table.metadata,
      current(table),
      { repairColumnMetrics: true },
    );

    assert.ok(result.report.entries[0].fields.includes('valueCounts'));
    assert.deepEqual(result.report.skipped, []);
  }
});

test('preserves repeated and floating metrics that cannot be tightened',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-metrics-types-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const inputSchema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'score', type: 'float', required: true },
        {
          id: 2,
          name: 'items',
          type: {
            type: 'list',
            'element-id': 3,
            element: 'long',
            'element-required': false,
          },
          required: false,
        },
      ],
    };
    let table = await LocalTable.create(directory, inputSchema, {
      formatVersion: 2,
      properties: {
        'commit.manifest-merge.enabled': 'false',
        'schema.name-mapping.default': JSON.stringify([
          { 'field-id': 1, names: ['score'] },
          { 'field-id': 2, names: ['items'] },
        ]),
      },
    });
    const location = new URL(
      'data/metrics.parquet', table.metadata.location + '/',
    );
    await mkdir(new URL('data/', table.metadata.location + '/'));
    const original = encodeParquet(inputSchema, [
      { score: 1.5, items: [1n, 2n] },
      { score: 2.5, items: [3n] },
    ]);
    const floatingBound = encodeSingleValue('float', -99);
    await writeFile(location, original);
    table = await table.appendFiles([{
      path: location.href,
      format: 'PARQUET',
      recordCount: 2n,
      fileSize: BigInt(original.length),
      partition: {},
      valueCounts: new Map([[3, 99n]]),
      nanCounts: new Map([[1, 0n]]),
      lowerBounds: new Map([[1, floatingBound]]),
    }], { trustFileMetadata: true });
    await writeFile(location, encodeParquet(inputSchema, [
      { score: 3.5, items: [4n] },
    ]));

    const result = await table.repairFileMetrics({
      repairColumnMetrics: true,
      dryRun: false,
      readLimits: { inFlightReadBytes: 1_000_000 },
    });

    const [{ file }] = await result.table.planFiles();
    assert.equal(file.recordCount, 1n);
    assert.equal(file.valueCounts.get(3), 99n);
    assert.equal(file.nanCounts.get(1), 0n);
    assert.deepEqual(file.lowerBounds.get(1), floatingBound);
  },
);

test('repairs ORC metrics with explicit ORC read options', async (t) => {
  let table = await create(t, 2);
  const location = new URL('data.orc', table.metadata.location + '/');
  const { bytes } = encodeOrc(schema, values([1, 2]));
  await writeFile(location, bytes);
  table = await table.appendFiles([{
    path: location.href,
    format: 'ORC',
    recordCount: 2n,
    fileSize: BigInt(bytes.length),
    valueCounts: new Map([[1, 99n]]),
  }], { trustFileMetadata: true });

  const result = await table.repairFileMetrics({
    repairColumnMetrics: true,
    orc: {},
  });

  assert.ok(result.entries[0].fields.includes('valueCounts'));
  assert.deepEqual(result.skipped, []);
});

test('excludes protected ORC fields before unreadable encrypted streams',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-metrics-orc-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const keys = [
      { fieldId: 1, name: 'id', version: 1, algorithm: 'aes-128-ctr' },
    ];
    let generated = 0;
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      properties: {
        'write.orc.column-encryption': JSON.stringify({ provider: 0, keys }),
      },
    });
    table = await table.append(values([1, 2]), {
      format: 'orc',
      orcEncryption: {
        provider: 0,
        keys,
        generateKey: () => {
          generated++;
          return {
            key: Buffer.alloc(16, generated),
            encryptedKey: Buffer.alloc(32, generated),
          };
        },
      },
    });

    const result = await table.repairFileMetrics({ repairColumnMetrics: true });

    assert.deepEqual(result.entries, []);
    assert.deepEqual(
      result.skipped.map(({ reason }) => reason), ['unreadable'],
    );
  },
);

for (const attachment of ['column file', 'deletion vector']) {
  test(`v4 skips repairs that misalign a ${attachment}`, async (t) => {
    let table = await create(t, 4);
    table = await table.append(values([1, 2, 3]));
    const [{ file }] = await table.planFiles();
    table = attachment === 'column file'
      ? await table.updateWhere(
          { op: 'eq', column: 'id', value: 1 },
          { id: 10 },
          { columnFiles: true },
        )
      : await table.deletePositions([{ path: file.path, position: 2n }]);
    await writeFile(
      new URL(file.path), encodeParquet(schema, values([1, 2])),
    );
    const result = await table.repairFileMetrics({
      dryRun: false,
      repairColumnMetrics: true,
      signal: new AbortController().signal,
    });
    assert.equal(result.table, table);
    assert.deepEqual(result.entries, []);
    assert.deepEqual(result.skipped, [{
      path: file.path, reason: 'position-aligned-files',
    }]);
  });
}

test('v4 repairs a row count when the deletion vector still fits', async (t) => {
  let table = await create(t, 4);
  table = await table.append(values([1, 2, 3]));
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 0n }]);
  await writeFile(new URL(file.path), encodeParquet(schema, values([1, 2])));
  const result = await table.repairFileMetrics({
    dryRun: false,
    repairColumnMetrics: true,
    readLimits: { puffinBlobBytes: 1_000_000 },
  });
  assert.equal(result.entries.length, 1);
  assert.deepEqual(result.skipped, []);
  assert.deepEqual(await ids(result.table), [2]);
});

test('skips inherited position-delete repairs after a v4 upgrade', async (t) => {
  let table = await create(t, 2);
  table = await table.append(values([1, 2, 3]));
  const [{ file: data }] = await table.planFiles();
  table = await table.deletePositions([{ path: data.path, position: 0n }]);
  table = await table.upgrade(4);
  const original = (await table.planFiles())[0].deletes[0].file;
  await writeFile(new URL(original.path), encodeParquet(positionSchema, [
    { file_path: data.path, pos: 0n },
    { file_path: data.path, pos: 1n },
  ]));

  const result = await table.repairFileMetrics({ repairColumnMetrics: true });

  assert.deepEqual(result.entries, []);
  assert.deepEqual(result.skipped, [{
    path: original.path,
    reason: 'inherited-delete-manifest',
  }]);
});


test('ignores Puffin deletion vectors during file metric repair', async (t) => {
  let table = await create(t, 3);
  table = await table.append(values([1]));
  const [{ file }] = await table.planFiles();
  const { bytes, blobs: [blob] } = writeDeletionVectorPuffin([
    { path: file.path, positions: [0n] },
  ]);
  const path = new URL('delete.puffin', table.metadata.location + '/');
  await writeFile(path, bytes);
  table = await table.rowDelta({
    addDeleteFiles: [{
      path: path.href,
      format: 'PUFFIN',
      content: FileContent.PositionDeletes,
      referencedDataFile: file.path,
      recordCount: blob.cardinality,
      fileSize: BigInt(bytes.length),
      contentOffset: blob.offset,
      contentSize: blob.length,
      partition: {},
    }],
  });
  assert.equal((await table.planFiles())[0].deletes[0].file.format, 'PUFFIN');

  const result = await table.repairFileMetrics();
  assert.equal(result.table, table);
  assert.deepEqual(result.entries, []);
  assert.deepEqual(result.skipped, []);
});
