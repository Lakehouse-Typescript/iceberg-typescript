import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { encodeRows } from '../../dist/avro/table/writer.js';
import { incrementalPartitionStatistics }
  from '../../dist/partition-statistics/incremental.js';
import { readStatisticsFile }
  from '../../dist/partition-statistics/read-file.js';
import { statsSchema } from '../../dist/partition-statistics/schema.js';
import { partitionSpecsById } from '../../dist/metadata/index.js';
import { loadSnapshotManifests }
  from '../../dist/manifests/snapshot-manifests.js';
import { partitionProjection } from '../../dist/partition/projection.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { ManifestContent } from '../../dist/manifests/wire.js';
import { createTable, snapshotId } from './partition-statistics-fixture.mjs';

const current = {
  'snapshot-id': 2n,
  'parent-snapshot-id': 1n,
  'schema-id': 0,
  'manifest-list': 'memory://current-manifests',
};

function run({
  snapshot = current,
  table = {
    'format-version': 2,
    'partition-statistics': [{ 'snapshot-id': 1n }],
  },
  projection = { unfamiliar: new Set(), fields: [] },
  manifests = [],
  snapshots = new Map(),
} = {}) {
  return incrementalPartitionStatistics(
    {}, table, snapshot, projection, manifests, new Map(), snapshots, {},
  );
}

test('skips incremental planning when prerequisites or row deletes block reuse',
  async () => {
    assert.equal(await run({
      projection: { unfamiliar: new Set([1]), fields: [] },
    }), undefined);
    assert.equal(await run({
      snapshot: { ...current, 'manifest-list': undefined },
    }), undefined);
    assert.equal(await run({
      table: { 'format-version': 2 },
    }), undefined);
    assert.equal(await run({
      manifests: [{
        content: ManifestContent.Deletes,
        addedFilesCount: 1,
        existingFilesCount: 0,
      }],
    }), undefined);
  },
);

test('requires a registered ancestor with a manifest list and matching schema',
  async () => {
    const descriptor = { 'snapshot-id': 1n };
    const ancestor = { 'snapshot-id': 1n, 'schema-id': 0 };
    const snapshots = new Map([[1n, ancestor]]);
    assert.equal(await run({ snapshots }), undefined);
    assert.equal(await run({
      snapshot: { ...current, 'parent-snapshot-id': undefined },
    }), undefined);

    assert.equal(await run({
      table: {
        'format-version': 2,
        'partition-statistics': [descriptor],
      },
      snapshots: new Map([[
        1n,
        { ...ancestor, 'manifest-list': 'memory://ancestor-manifests' },
      ]]),
      snapshot: { ...current, 'schema-id': 1 },
    }), undefined);
  },
);

test('reuses v3 ancestor statistics for append-only manifest changes', async (t) => {
  let table = await createTable(t, { formatVersion: 3 });
  table = await table.append([{ id: 1n, region: 'north' }]);
  table = await table.writePartitionStatistics({ format: 'avro' });
  table = await table.append([{ id: 2n, region: 'south' }]);

  const metadata = table.metadata;
  const snapshot = metadata.snapshots.find(
    (item) => item['snapshot-id'] === snapshotId(table),
  );
  const manifests = await loadSnapshotManifests(
    localFileIO, snapshot, metadata,
  );
  const snapshots = new Map(
    metadata.snapshots.map((item) => [item['snapshot-id'], item]),
  );
  const result = await incrementalPartitionStatistics(
    localFileIO,
    metadata,
    snapshot,
    partitionProjection(metadata),
    manifests,
    partitionSpecsById(metadata),
    snapshots,
    {},
  );

  assert.ok(result);
  assert.deepEqual(
    result.map((row) => row.partition.region),
    ['north', 'south'],
  );
  assert.deepEqual(result.map((row) => row.dv_count), [0, 0]);
  assert.equal(
    result.reduce((total, row) => total + row.total_record_count, 0n),
    2n,
  );
});

test('applies removed and added manifests for a partition replacement', async (t) => {
  let table = await createTable(t);
  table = await table.append([{ id: 1n, region: 'north' }]);
  table = await table.append([{ id: 2n, region: 'south' }]);
  table = await table.append([{ id: 4n, region: 'west' }]);
  table = await table.writePartitionStatistics({ format: 'avro' });
  const ancestorId = snapshotId(table);
  table = await table.replacePartitions([{ id: 3n, region: 'north' }]);

  const metadata = table.metadata;
  const snapshot = metadata.snapshots.find(
    (item) => item['snapshot-id'] === snapshotId(table),
  );
  const ancestor = metadata.snapshots.find(
    (item) => item['snapshot-id'] === ancestorId,
  );
  const manifests = await loadSnapshotManifests(
    localFileIO, snapshot, metadata,
  );
  const prior = await loadSnapshotManifests(localFileIO, ancestor, metadata);
  const snapshots = new Map(
    metadata.snapshots.map((item) => [item['snapshot-id'], item]),
  );

  assert.ok(prior.length > 0);
  assert.ok(manifests.length > 0);
  const result = await incrementalPartitionStatistics(
    localFileIO,
    metadata,
    snapshot,
    partitionProjection(metadata),
    manifests,
    partitionSpecsById(metadata),
    snapshots,
    {},
  );
  assert.ok(result);
  assert.deepEqual(
    result.map((row) => [row.partition.region, row.data_record_count]),
    [['north', 1n], ['south', 1n], ['west', 1n]],
  );
});

test('falls back when ancestor statistics have unsafe counts or timestamps',
  async (t) => {
    let table = await createTable(t, { formatVersion: 3 });
    table = await table.append([{ id: 1n, region: 'north' }]);
    table = await table.writePartitionStatistics({ format: 'avro' });
    table = await table.append([{ id: 2n, region: 'north' }]);

    const metadata = table.metadata;
    const snapshot = metadata.snapshots.find(
      (item) => item['snapshot-id'] === snapshotId(table),
    );
    const manifests = await loadSnapshotManifests(
      localFileIO, snapshot, metadata,
    );
    const snapshots = new Map(
      metadata.snapshots.map((item) => [item['snapshot-id'], item]),
    );
    const [descriptor] = metadata['partition-statistics'];
    const projection = partitionProjection(metadata);
    const schema = statsSchema(metadata, projection.fields, true);
    const rows = await Array.fromAsync(
      readStatisticsFile(localFileIO, descriptor, schema, {}),
    );
    assert.ok(rows.length > 0);

    const invalidRows = [
      ['negative data rows', (row) => ({ ...row, data_record_count: -1n })],
      ['no data files', (row) => ({ ...row, data_file_count: 0 })],
      ['negative data size', (row) => ({
        ...row,
        total_data_file_size_in_bytes: -1n,
      })],
      ['inconsistent total rows', (row) => ({
        ...row,
        total_record_count: row.data_record_count + 1n,
      })],
      ['unknown partition spec', (row) => ({ ...row, spec_id: 999 })],
      ['position deletes', (row) => ({
        ...row,
        position_delete_record_count: 1n,
      })],
      ['position delete files', (row) => ({
        ...row,
        position_delete_file_count: 1,
      })],
      ['equality deletes', (row) => ({
        ...row,
        equality_delete_record_count: 1n,
      })],
      ['equality delete files', (row) => ({
        ...row,
        equality_delete_file_count: 1,
      })],
      ['deletion vectors', (row) => ({ ...row, dv_count: 1 })],
      ['unknown update snapshot', (row) => ({
        ...row,
        last_updated_snapshot_id: 999n,
      })],
      ['missing update snapshot', (row) => ({
        ...row,
        last_updated_snapshot_id: null,
      })],
      ['mismatched update time', (row) => ({
        ...row,
        last_updated_at: row.last_updated_at + 1n,
      })],
    ];

    for (const [name, update] of invalidRows) {
      const bytes = encodeRows(schema, rows.map(update));
      const path = descriptor['statistics-path'].replace(
        /\.avro$/,
        '-' + randomUUID() + '.avro',
      );
      await localFileIO.write(path, bytes);
      const changedMetadata = {
        ...metadata,
        'partition-statistics': [{
          ...descriptor,
          'statistics-path': path,
          'file-size-in-bytes': BigInt(bytes.length),
        }],
      };
      assert.equal(
        await incrementalPartitionStatistics(
          localFileIO,
          changedMetadata,
          snapshot,
          projection,
          manifests,
          partitionSpecsById(metadata),
          snapshots,
          {},
        ),
        undefined,
        name,
      );
    }

    const duplicate = encodeRows(schema, [rows[0], rows[0]]);
    const path = descriptor['statistics-path'].replace(
      /\.avro$/,
      '-' + randomUUID() + '.avro',
    );
    await localFileIO.write(path, duplicate);
    const changedMetadata = {
      ...metadata,
      'partition-statistics': [{
        ...descriptor,
        'statistics-path': path,
        'file-size-in-bytes': BigInt(duplicate.length),
      }],
    };
    assert.equal(
      await incrementalPartitionStatistics(
        localFileIO,
        changedMetadata,
        snapshot,
        projection,
        manifests,
        partitionSpecsById(metadata),
        snapshots,
        {},
      ),
      undefined,
      'duplicate partition keys',
    );

    const equalTimeSnapshots = new Map(snapshots);
    equalTimeSnapshots.set(snapshot['snapshot-id'], {
      ...snapshot,
      'timestamp-ms': Number(rows[0].last_updated_at),
    });
    assert.equal(
      await incrementalPartitionStatistics(
        localFileIO,
        metadata,
        snapshot,
        projection,
        manifests,
        partitionSpecsById(metadata),
        equalTimeSnapshots,
        {},
      ),
      undefined,
      'a same-time update from a different snapshot',
    );
  },
);

test('recomputes when a statistics ancestor contains row deletes', async (t) => {
  let table = await createTable(t, {
    properties: { 'write.delete.mode': 'merge-on-read' },
  });
  table = await table.append([
    { id: 1n, region: 'north' },
    { id: 2n, region: 'north' },
  ]);
  const [data] = await table.planFiles();
  table = await table.deletePositions([
    { path: data.file.path, position: 0n },
  ]);
  const ancestorId = snapshotId(table);
  table = await table.writePartitionStatistics({ format: 'avro' });
  table = await table.compact({ paths: [data.file.path], format: 'avro' });

  const metadata = table.metadata;
  const snapshot = metadata.snapshots.find(
    (item) => item['snapshot-id'] === snapshotId(table),
  );
  const ancestor = metadata.snapshots.find(
    (item) => item['snapshot-id'] === ancestorId,
  );
  const manifests = await loadSnapshotManifests(
    localFileIO, snapshot, metadata,
  );
  const prior = await loadSnapshotManifests(localFileIO, ancestor, metadata);
  assert.ok(prior.some((manifest) =>
    manifest.content === ManifestContent.Deletes &&
    (manifest.addedFilesCount !== 0 || manifest.existingFilesCount !== 0),
  ));
  assert.ok(!manifests.some((manifest) =>
    manifest.content === ManifestContent.Deletes &&
    (manifest.addedFilesCount !== 0 || manifest.existingFilesCount !== 0),
  ));

  const snapshots = new Map(
    metadata.snapshots.map((item) => [item['snapshot-id'], item]),
  );
  const result = await incrementalPartitionStatistics(
    localFileIO,
    metadata,
    snapshot,
    partitionProjection(metadata),
    manifests,
    partitionSpecsById(metadata),
    snapshots,
    {},
  );
  assert.equal(result, undefined);
  assert.deepEqual(await table.computePartitionStatistics(), [
    {
      partition: { region: 'north' },
      spec_id: 0,
      data_record_count: 1n,
      data_file_count: 1,
      total_data_file_size_in_bytes:
        (await table.planFiles())[0].file.fileSize,
      position_delete_record_count: 0n,
      position_delete_file_count: 0,
      equality_delete_record_count: 0n,
      equality_delete_file_count: 0,
      total_record_count: 1n,
      last_updated_at: BigInt(snapshot['timestamp-ms']),
      last_updated_snapshot_id: snapshot['snapshot-id'],
    },
  ]);
});

test('rejects duplicate or rewritten manifest histories for incremental reuse',
  async (t) => {
    let table = await createTable(t);
    table = await table.append([{ id: 1n, region: 'north' }]);
    const ancestorId = snapshotId(table);
    table = await table.writePartitionStatistics({ format: 'avro' });
    table = await table.append([{ id: 2n, region: 'south' }]);

    const metadata = table.metadata;
    const snapshot = metadata.snapshots.find(
      (item) => item['snapshot-id'] === snapshotId(table),
    );
    const ancestor = metadata.snapshots.find(
      (item) => item['snapshot-id'] === ancestorId,
    );
    const manifests = await loadSnapshotManifests(
      localFileIO, snapshot, metadata,
    );
    const prior = await loadSnapshotManifests(localFileIO, ancestor, metadata);
    const projection = partitionProjection(metadata);
    const specs = partitionSpecsById(metadata);
    const snapshots = new Map(
      metadata.snapshots.map((item) => [item['snapshot-id'], item]),
    );
    const incremental = (current) => incrementalPartitionStatistics(
      localFileIO,
      metadata,
      snapshot,
      projection,
      current,
      specs,
      snapshots,
      {},
    );

    assert.ok(manifests.length > 0);
    assert.ok(prior.length > 0);
    assert.equal(
      await incremental([...manifests, manifests[0]]),
      undefined,
    );

    const inherited = manifests.find((item) =>
      prior.some((previous) => previous.path === item.path),
    );
    assert.ok(inherited);
    const mismatches = [
      ['partition spec', (item) => ({
        partitionSpecId: item.partitionSpecId + 1,
      })],
      ['content', () => ({
        content: ManifestContent.Deletes,
        addedFilesCount: 0,
        existingFilesCount: 0,
      })],
      ['snapshot', (item) => ({ snapshotId: item.snapshotId + 1n })],
      ['sequence', (item) => ({ sequenceNumber: item.sequenceNumber + 1n })],
      ['length', (item) => ({ length: BigInt(item.length) + 1n })],
      ['row ID', () => ({ firstRowId: 1n })],
      ['added files', (item) => ({
        addedFilesCount: (item.addedFilesCount ?? 0) + 1,
      })],
      ['existing files', (item) => ({
        existingFilesCount: (item.existingFilesCount ?? 0) + 1,
      })],
      ['deleted files', (item) => ({
        deletedFilesCount: (item.deletedFilesCount ?? 0) + 1,
      })],
      ['key metadata', () => ({ keyMetadata: Uint8Array.of(1) })],
    ];
    for (const [name, change] of mismatches) {
      const rewritten = manifests.map((item) =>
        item.path === inherited.path ? { ...item, ...change(item) } : item,
      );
      assert.equal(await incremental(rewritten), undefined, name);
    }
  },
);
