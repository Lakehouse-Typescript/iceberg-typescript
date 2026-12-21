import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileTask } from '../scans/scan-task-fixture.mjs';
import { IcebergTable, stringifyIcebergJson } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { decodeV4Manifest, encodeV4Manifest }
  from '../../dist/manifests/v4/codec.js';
import { writeDeletionVectorPuffin }
  from '../../dist/entrypoints/puffin.js';
import { FileContent } from '../../dist/manifests/index.js';
import { openPuffin } from '../../dist/puffin/index.js';
import { resolveMetadataPath } from '../../dist/metadata/location.js';
import {
  create,
  current,
  ids,
  root,
  schema,
  values,
} from './snapshot-fixture.mjs';

test('refreshes statistics even when a v4 manifest is within the target',
  async (t) => {
    let table = await create(t, 4);
    table = await table.append(values([1, 2]));
    assert.equal(await table.rewriteManifests({ skipIfOptimal: true }), table);
    const refreshed = await table.rewriteManifests({
      skipIfOptimal: true, refreshStatistics: true,
    });
    assert.notEqual(
      current(refreshed)['snapshot-id'], current(table)['snapshot-id'],
    );
    assert.deepEqual(await ids(refreshed), [1, 2]);
  });

for (const legacy of [false, true]) {
  test(`limits v4 leaf reads with legacy deletes ${legacy}`, async (t) => {
    let table = await create(t, legacy ? 2 : 4);
    if (legacy) {
      table = await table.append(values([-2, -1]));
      table = await table.deleteEqual(['id'], values([-2]));
      table = await table.upgrade(4);
    }
    for (const id of [1, 2, 3, 4, 5, 6]) {
      table = await table.append(values([id]));
    }
    const locations = new Set((await root(table)).files
      .filter((file) => file.manifestInfo?.formatVersion === 4)
      .map(({ location }) =>
        resolveMetadataPath(table.metadata.location, location),
      )
    );
    assert.equal(locations.size, 6);
    const opened = [];
    const reader = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(path, signal) {
        if (locations.has(path)) {
          opened.push(path);
        }
        return localFileIO.read(path, signal);
      },
    });
    const options = { limit: 1, fileConcurrency: 1 };
    assert.deepEqual(await ids(reader, options), legacy ? [-1] : [1]);
    assert.equal(opened.length, legacy ? 0 : 1);
    opened.length = 0;
    const where = { op: 'eq', column: 'id', value: 3 };
    assert.deepEqual(await ids(reader, { ...options, where }), [3]);
    assert.equal(opened.length, 1);
  });
}

test(
  'keeps an absolute Puffin target in the manifest after refreshing stats',
  async (t) => {
    let table = await create(t, 4);
    table = await table.append(values([1, 2, 3]));
    const [{ file: data }] = await table.planFiles();
    const path = table.metadata.location + '/data/vector.puffin';
    const { bytes, blobs: [blob] } = writeDeletionVectorPuffin([
      { path: data.path, positions: [0n] },
    ]);
    await writeFile(new URL(path), bytes);
    table = await table.rowDelta({
      addDeleteFiles: [{
        path,
        format: 'PUFFIN',
        content: FileContent.PositionDeletes,
        referencedDataFile: data.path,
        recordCount: blob.cardinality,
        fileSize: BigInt(bytes.length),
        contentOffset: blob.offset,
        contentSize: blob.length,
        partition: {},
      }],
    });
    table = await table.rewriteManifests({ refreshStatistics: true });
    const { files: leaves } = await root(table);
    const entries = (await Promise.all(leaves.map(async (leaf) =>
      decodeV4Manifest(await localFileIO.read(
        new URL(leaf.location, table.metadata.location + '/').href,
      )),
    ))).flatMap(({ files }) => files);
    const entry = entries.find((file) => file.deletionVector);
    assert.ok(entry?.deletionVector);
    const vector = await openPuffin(bytes);
    assert.equal(
      entry.location, vector.blobs[0].properties['referenced-data-file'],
    );
    assert.equal(entry.tightStats, true);
    assert.deepEqual(await ids(table), [2, 3]);
  },
);

test(
  'keeps the historical empty spec ID of a root-inlined file after void partition evolution',
  async (t) => {
    let table = await create(t, 4);
    table = await table.updateProperties({
      'commit.v4.root-inline-max-files': '4',
    });
    table = await table.append(values([1]));
    const first = current(table)['snapshot-id'];
    assert.ok(
      (await root(table)).files.every((file) => file.contentType === 0),
    );
    table = await table.updatePartitionSpec([
      { name: 'retired_id', 'source-id': 1, transform: 'void' },
    ]);
    table = await table.append(values([2]));
    assert.ok(
      (await root(table)).files.every((file) => file.contentType === 0),
    );
    const tasks = (await table.planFiles()).sort((a, b) => a.specId - b.specId);
    assert.deepEqual(
      tasks.map(({ specId, file }) => [specId, file.partition]),
      [
        [0, {}],
        [1, { retired_id: null }],
      ],
    );
    const columns = ['id', '_spec_id', '_partition'];
    const oldRow = { id: 1, _spec_id: 0, _partition: { retired_id: null } };
    const scans = await Array.fromAsync(table.scan({ columns }));
    assert.deepEqual(
      scans.sort((a, b) => a.id - b.id),
      [oldRow, { id: 2, _spec_id: 1, _partition: { retired_id: null } }],
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ columns, snapshotId: first })),
      [oldRow],
    );
  },
);

test('splits multi-entry v4 manifest rewrites at the configured size', async (
  t) => {
  let table = await create(t, 4);
  table = await table.append(values([1, 2]), { maxRowsPerFile: 1 });
  assert.equal((await root(table)).files.length, 1);
  const tasks = (plan) => plan.map(fileTask);
  const before = tasks(await table.planFiles());
  table = await table.rewriteManifests({ targetSizeBytes: 1 });
  const { files } = await root(table);
  assert.deepEqual(
    files.map((file) => file.recordCount),
    [1n, 1n],
  );
  assert.deepEqual(tasks(await table.planFiles()), before);
});

test('splits fresh v4 leaves at the configured manifest size', async (t) => {
  let table = await create(t, 4);
  table = await table.updateProperties({
    'commit.manifest.target-size-bytes': '2048',
  });
  table = await table.append(values([1, 2, 3]), { maxRowsPerFile: 1 });
  assert.deepEqual((await root(table)).files.map((leaf) => leaf.recordCount), [
    1n, 1n, 1n,
  ]);
  const tasks = await table.planFiles();
  assert.deepEqual(tasks.map(({ file }) => file.firstRowId), [0n, 1n, 2n]);
  assert.deepEqual(await ids(table), [1, 2, 3]);
});

test(
  'retains stats-only expressions over fields untouched by a v4 column update',
  async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-v4-overlay-stats-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    const columns = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'label', type: 'string', required: false },
      ],
    };
    let table = await LocalTable.create(path, columns, {
      formatVersion: 4,
      statsFields: [
        {
          type: 'expr-value',
          'data-type': 'int',
          expr: {
            type: 'apply',
            function: 'twice',
            arguments: [{ type: 'reference', id: 1 }],
          },
        },
      ],
    });
    table = await table.append([{ id: 1, label: 'old' }], {
      statsFunctions: (name) =>
        name === 'twice'
          ? { type: 'int', deterministic: true, evaluate: (value) => value * 2 }
          : undefined,
    });
    const metricId = table.metadata['stats-fields'][0]['field-id'];
    const [original] = await table.planFiles();
    assert.equal(
      Buffer.from(original.file.lowerBounds.get(metricId)).readInt32LE(),
      2,
    );
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 1 },
      { label: 'new' },
      { columnFiles: true },
    );
    const [updated] = await table.planFiles();
    assert.deepEqual(
      updated.file.lowerBounds.get(metricId),
      original.file.lowerBounds.get(metricId),
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      { id: 1, label: 'new' },
    ]);
    table = await table.rewriteManifests({ refreshStatistics: true });
    const [refreshed] = await table.planFiles();
    assert.deepEqual(
      refreshed.file.lowerBounds.get(metricId),
      original.file.lowerBounds.get(metricId),
    );
    assert.equal(refreshed.file.tightStats, false);
  },
);

test(
  'prunes v4 leaves with complete root bounds before opening their manifests',
  async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-v4-leaf-pruning-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    const optional = {
      ...schema,
      fields: [{ ...schema.fields[0], required: false }],
    };
    let table = await LocalTable.create(path, optional, { formatVersion: 4 });
    table = await table.append(values([1, 2]), { maxRowsPerFile: 1 });
    table = await table.append(values([90, 91]), { maxRowsPerFile: 1 });
    table = await table.append(values([null, 100]), { maxRowsPerFile: 1 });
    const {
      files: [low, high, incomplete],
    } = await root(table);
    assert.equal(low.contentStats.get(1).lowerBound, 1);
    assert.equal(low.contentStats.get(1).upperBound, 2);
    assert.equal(high.contentStats.get(1).lowerBound, 90);
    assert.equal(incomplete.contentStats, undefined);

    await assert.rejects(table.planFiles({
      readLimits: { parquetPageValues: 2 },
    }), { icebergCode: 'DATA_SIZE_LIMIT' });

    const reads = [];
    const reader = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata),
      table.metadataLocation,
      {
        read(location, signal) {
          reads.push(location);
          return localFileIO.read(location, signal);
        },
      },
    );
    assert.deepEqual(
      await ids(reader, { where: { op: 'eq', column: 'id', value: 1 } }),
      [1],
    );
    const address = (file) =>
      new URL(file.location, table.metadata.location + '/').href;
    assert.ok(reads.includes(address(low)));
    assert.ok(!reads.includes(address(high)));
    assert.ok(reads.includes(address(incomplete)));
    reads.length = 0;
    assert.deepEqual(
      await ids(reader, { where: { op: 'is-null', column: 'id' } }),
      [null],
    );
    assert.ok(reads.includes(address(high)));
  },
);

test('projects v4 stats and skips a fully masked leaf', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-v4-planning-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  const wide = {
    ...schema,
    fields: [...schema.fields, {
      id: 2, name: 'label', type: 'string', required: true,
    }],
  };
  let table = await LocalTable.create(path, wide, { formatVersion: 4 });
  table = await table.append([{ id: 1, label: 'first' }]);
  const [{ file: first }] = await table.planFiles();
  const { files: [firstLeaf] } = await root(table);
  table = await table.append([{ id: 2, label: 'second' }]);
  table = await table.removeFiles([first.path]);
  const reads = [];
  const reader = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(table.metadata),
    table.metadataLocation,
    {
      read(location, signal) {
        reads.push(location);
        return localFileIO.read(location, signal);
      },
    },
  );
  const [{ file }] = await reader.planFiles({
    where: { op: 'eq', column: 'id', value: 2 },
    statsFields: ['label'],
  });
  assert.deepEqual([...file.lowerBounds.keys()], [2]);
  const oldLeaf = new URL(firstLeaf.location, table.metadata.location + '/');
  assert.ok(!reads.includes(oldLeaf.href));
  const { files: leaves } = await root(table);
  const leaf = leaves.find(({ location }) => location !== firstLeaf.location);
  const bytes = await localFileIO.read(
    new URL(leaf.location, table.metadata.location + '/').href,
  );
  const { files: [projected] } =
    await decodeV4Manifest(bytes, undefined, undefined, new Set([2]));
  assert.deepEqual([...projected.contentStats.keys()], [2]);
});

test(
  'refreshes tight v4 scalar statistics from visible rows without replacing data files',
  async (t) => {
    let table = await create(t, 4);
    table = await table.append(values([1, 2, 90]));
    const [original] = await table.planFiles();
    table = await table.deletePositions([
      { path: original.file.path, position: 2n },
    ]);
    const [deleted] = await table.planFiles();
    assert.equal(deleted.file.tightStats, false);
    assert.equal(
      Buffer.from(deleted.file.upperBounds.get(1)).readInt32LE(),
      90,
    );
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 2 },
      { id: 4 },
      { columnFiles: true },
    );
    const [updated] = await table.planFiles();
    const before = await Array.fromAsync(table.scan({ lineage: true }));
    table = await table.rewriteManifests({ refreshStatistics: true });
    const [refreshed] = await table.planFiles();
    assert.equal(current(table).summary.operation, 'replace');
    assert.equal(refreshed.file.path, original.file.path);
    assert.equal(refreshed.file.recordCount, 3n);
    assert.equal(refreshed.file.tightStats, true);
    assert.equal(refreshed.file.valueCounts.get(1), 2n);
    assert.equal(
      Buffer.from(refreshed.file.upperBounds.get(1)).readInt32LE(),
      4,
    );
    assert.equal(refreshed.fileSequenceNumber, updated.fileSequenceNumber);
    assert.equal(refreshed.dataSequenceNumber, updated.dataSequenceNumber);
    assert.deepEqual(refreshed.file.columnFiles, updated.file.columnFiles);
    assert.deepEqual(
      refreshed.file.deletionVector,
      updated.file.deletionVector,
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ lineage: true })),
      before,
    );
  },
);

test(
  'does not use loose v4 counts to prune rows or return exact aggregates',
  async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-v4-loose-stats-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    const optional = {
      ...schema,
      fields: [{ ...schema.fields[0], required: false }],
    };
    let table = await LocalTable.create(path, optional, { formatVersion: 4 });
    table = await table.append(values([null, 4, 7]));
    const catalog = await root(table);
    const leaf = catalog.files[0];
    const data = (
      await decodeV4Manifest(
        await localFileIO.read(table.metadata.location + '/' + leaf.location),
      )
    ).files[0];
    assert.equal(data.tightStats, true);
    const metadataOnly = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata),
      table.metadataLocation,
      {
        read(location, signal) {
          assert.notEqual(
            location,
            new URL(data.location, table.metadata.location + '/').href,
          );
          return localFileIO.read(location, signal);
        },
      },
    );
    const aggregates = [
      { op: 'count', column: 'id' },
      { op: 'min', column: 'id' },
      { op: 'max', column: 'id' },
    ];
    assert.deepEqual(await metadataOnly.aggregate(aggregates), [2n, 4, 7]);
    const file = {
      ...data,
      tracking: {
        ...leaf.tracking,
        ...Object.fromEntries(
          Object.entries(data.tracking).filter(
            ([, value]) => value !== undefined,
          ),
        ),
      },
      tightStats: undefined,
      contentStats: new Map([
        [1, { lowerBound: 1, upperBound: 8, valueCount: 3n, nullCount: 0n }],
      ]),
    };
    const loose = join(path, 'loose.parquet');
    await writeFile(
      loose,
      encodeV4Manifest([file], {
        schemaId: 0,
        contentStatsFields: optional.fields,
      }),
    );
    const state = structuredClone(table.metadata);
    state.snapshots[0]['root-manifest'] = 'loose.parquet';
    const reader = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(state),
      table.metadataLocation,
      localFileIO,
    );
    assert.deepEqual(
      await ids(reader, { where: { op: 'is-null', column: 'id' } }),
      [null],
    );
    assert.deepEqual(await reader.aggregate(aggregates), [2n, 4, 7]);
  },
);
