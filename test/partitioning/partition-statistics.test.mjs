import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable, stringifyIcebergJson } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { readManifestList } from '../../dist/entrypoints/manifests.js';
import {
  createTable,
  partitionSpec,
  schema,
  snapshotId,
} from './partition-statistics-fixture.mjs';

async function forgetExpiredSchemas(table, retainedSnapshots = 1) {
  const cutoff = Date.now() + 60_000;
  const expired = await table.expireSnapshots({
    olderThan: cutoff,
    now: cutoff,
    retainLast: 1,
  });
  const metadata = structuredClone(expired.metadata);
  assert.equal(metadata.snapshots.length, retainedSnapshots);
  const namedSchemas = new Set(
    metadata.snapshots.map((snapshot) => snapshot['schema-id']),
  );
  metadata.schemas = metadata.schemas.filter((schema) =>
    namedSchemas.has(schema['schema-id']),
  );
  await writeFile(
    new URL(expired.metadataLocation),
    stringifyIcebergJson(metadata),
  );
  return LocalTable.open(expired.directory);
}

test(
  'partition statistics recover retired field types after external schema cleanup',
  async (t) => {
    let table = await createTable(t);
    table = await table.append([
      { id: 1n, region: 'north' },
      { id: 2n, region: 'south' },
    ]);
    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema({ ...schema, fields: [schema.fields[0]] });
    table = await table.append([{ id: 3n }]);
    table = await table.writePartitionStatistics({ format: 'avro' });
    table = await forgetExpiredSchemas(table);

    const reads = [];
    const metadataOnly = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata),
      table.metadataLocation,
      {
        async read(path, signal) {
          assert.ok(
            !path.includes('/data/'),
            'partition statistics opened a data file',
          );
          reads.push(path);
          return localFileIO.read(path, signal);
        },
      },
    );
    const expected = [
      { region: null },
      { region: 'north' },
      { region: 'south' },
    ];
    assert.deepEqual(
      (await metadataOnly.readPartitionStatistics()).map(
        (row) => row.partition,
      ),
      expected,
    );
    assert.deepEqual(reads, [
      table.metadata['partition-statistics'][0]['statistics-path'],
    ]);
    const computed = await metadataOnly.computePartitionStatistics();
    assert.deepEqual(
      computed.map((row) => row.partition),
      expected,
    );
    table = await table.writePartitionStatistics({ format: 'parquet' });
    assert.deepEqual(await table.readPartitionStatistics(), computed);
    assert.deepEqual(
      await Array.fromAsync(
        table.scanPartitionStatistics({
          columns: ['data_record_count'],
          where: { op: 'eq', column: ['partition', 'region'], value: 'north' },
        }),
      ),
      [{ data_record_count: 1n }],
    );
  },
);

test(
  'partition statistics preserve a retired all-null field when no stored type survives',
  async (t) => {
    let table = await createTable(t);
    table = await table.append([{ id: 1n, region: 'north' }]);
    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema({ ...schema, fields: [schema.fields[0]] });
    table = await table.replacePartitions([{ id: 2n }]);
    table = await table.rewriteManifests();
    table = await forgetExpiredSchemas(table);

    const computed = await table.computePartitionStatistics();
    assert.deepEqual(
      computed.map((row) => row.partition),
      [{ region: null }],
    );
    table = await table.writePartitionStatistics();
    assert.deepEqual(await table.readPartitionStatistics(), computed);
    assert.deepEqual(
      await Array.fromAsync(
        table.scanPartitionStatistics({
          columns: ['partition'],
          where: { op: 'is-null', column: ['partition', 'region'] },
        }),
      ),
      [{ partition: { region: null } }],
    );
  },
);

test(
  'partition statistics widen a retained schema hint using historical manifest types',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-partial-partition-schemas-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const narrow = {
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], type: 'int' }],
    };
    const broad = {
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], type: 'long' }],
    };
    let table = await LocalTable.create(directory, narrow, {
      formatVersion: 2,
      partitionSpec,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    table = await table.append([{ id: 1n, region: 7 }]);
    table = await table.setRef('retained-int', snapshotId(table), 'tag');
    table = await table.updateSchema(broad);
    const wide = 3_000_000_000n;
    table = await table.append([
      { id: 2n, region: 7n },
      { id: 3n, region: wide },
    ]);
    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema({ ...schema, fields: [schema.fields[0]] });
    table = await table.append([{ id: 4n }]);
    table = await table.writePartitionStatistics({ format: 'avro' });
    table = await forgetExpiredSchemas(table, 2);
    assert.deepEqual(
      table.metadata.schemas.map(
        (schema) => schema.fields.find((field) => field.id === 2)?.type,
      ),
      ['int', undefined],
    );

    const expected = [{ region: null }, { region: 7n }, { region: wide }];
    assert.deepEqual(
      (await table.readPartitionStatistics()).map((row) => row.partition),
      expected,
    );
    const computed = await table.computePartitionStatistics();
    assert.deepEqual(
      computed.map((row) => row.partition),
      expected,
    );
    assert.equal(
      computed.find((row) => row.partition.region === 7n).data_record_count,
      2n,
    );
    table = await table.writePartitionStatistics({ format: 'parquet' });
    assert.deepEqual(await table.readPartitionStatistics(), computed);
    const where = (column) => ({
      op: 'eq',
      column: [column, 'region'],
      value: wide,
    });
    assert.deepEqual(
      await Array.fromAsync(
        table.scanPartitionStatistics({
          columns: ['partition'],
          where: where('partition'),
        }),
      ),
      [{ partition: { region: wide } }],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({
          columns: ['id', '_partition'],
          where: where('_partition'),
        }),
      ),
      [{ id: 3n, _partition: { region: wide } }],
    );
  },
);

test(
  'mutable partition values returned to callers do not change cached statistics',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-partition-stats-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], type: 'binary' }],
    };
    const table = await (
      await LocalTable.create(directory, definition, { partitionSpec })
    ).append([{ id: 1n, region: Uint8Array.of(1, 2, 3) }]);
    const [first] = await table.computePartitionStatistics();
    assert.deepEqual([...first.partition.region], [1, 2, 3]);
    first.partition.region[0] = 99;
    const [second] = await table.computePartitionStatistics();
    assert.deepEqual([...second.partition.region], [1, 2, 3]);
  },
);

test(
  'incremental partition statistics read changed manifests and agree with a full recomputation',
  async (t) => {
    let table = await createTable(t, {
      properties: { 'write.delete.mode': 'merge-on-read' },
    });
    for (let id = 0; id < 8; id++) {
      table = await table.append([{ id: BigInt(id), region: `region-${id}` }]);
    }
    const removed = (await table.planFiles()).find(
      (task) => task.file.partition.region === 'region-5',
    ).file.path;
    table = await table.writePartitionStatistics({ format: 'avro' });
    const previous =
      table.metadata['partition-statistics'][0]['statistics-path'];
    table = await table.append([
      { id: 8n, region: null },
      { id: 9n, region: 'region-1' },
      { id: 10n, region: 'region-1' },
    ]);
    table = await table.removeFiles([removed]);

    const metadata = structuredClone(table.metadata);
    const current = metadata.snapshots.find(
      (snapshot) => snapshot['snapshot-id'] === snapshotId(table),
    );
    const manifestPaths = new Set(
      readManifestList(await localFileIO.read(current['manifest-list'])).map(
        (file) => file.path,
      ),
    );
    const reads = [];
    const io = {
      async read(path, signal) {
        reads.push(path);
        return localFileIO.read(path, signal);
      },
    };
    const withAncestor = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
      io,
    );
    const actual = await withAncestor.computePartitionStatistics();
    assert.ok(reads.includes(previous));
    assert.equal(reads.filter((path) => manifestPaths.has(path)).length, 2);

    const withoutAncestor = IcebergTable.fromMetadataJson(
      stringifyIcebergJson({ ...metadata, 'partition-statistics': [] }),
      table.metadataLocation,
    );
    assert.deepEqual(
      actual,
      await withoutAncestor.computePartitionStatistics(),
    );
    assert.equal(
      actual.find((row) => row.partition.region === 'region-5').data_file_count,
      0,
    );
    assert.equal(
      actual.find((row) => row.partition.region === 'region-1').data_file_count,
      2,
    );
    assert.equal(actual[0].partition.region, null);

    table = await table.setRef(
      'earlier',
      metadata.snapshots[0]['snapshot-id'],
      'branch',
    );
    table = await table.append([{ id: 10n, region: 'branch' }], {
      branch: 'earlier',
    });
    reads.length = 0;
    const branch = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata),
      table.metadataLocation,
      io,
    );
    assert.deepEqual(
      (await branch.computePartitionStatistics({ ref: 'earlier' })).map(
        (row) => row.partition.region,
      ),
      ['branch', 'region-0'],
    );
    assert.ok(!reads.includes(previous));

    const exact = await table.deleteWhere(
      { op: 'eq', column: 'id', value: 9n },
      { format: 'parquet' },
    );
    assert.equal(
      (await Array.fromAsync(exact.scanMetadata('delete_files'))).length,
      1,
    );
    const rows = await exact.computePartitionStatistics({ exact: true });
    assert.equal(
      rows.find((row) => row.partition.region === 'region-1')
        .total_record_count,
      2n,
    );
  },
);

test(
  'recomputes when the current snapshot contains row-delete files',
  async (t) => {
    let table = await createTable(t, {
      properties: { 'write.delete.mode': 'merge-on-read' },
    });
    table = await table.append([
      { id: 1n, region: 'north' },
      { id: 2n, region: 'south' },
      { id: 4n, region: 'north' },
    ]);
    table = await table.deleteWhere({
      op: 'eq', column: 'id', value: 1n,
    });
    table = await table.writePartitionStatistics({ format: 'avro' });
    const statisticsPath =
      table.metadata['partition-statistics'][0]['statistics-path'];
    table = await table.append([{ id: 3n, region: 'north' }]);
    assert.equal(
      (await Array.fromAsync(table.scanMetadata('delete_files'))).length,
      1,
    );

    const reads = [];
    const metadataOnly = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata),
      table.metadataLocation,
      {
        async read(path, signal) {
          reads.push(path);
          return localFileIO.read(path, signal);
        },
      },
    );
    const actual = await metadataOnly.computePartitionStatistics();
    assert.ok(!reads.includes(statisticsPath));

    const withoutAncestor = IcebergTable.fromMetadataJson(
      stringifyIcebergJson({
        ...table.metadata,
        'partition-statistics': [],
      }),
      table.metadataLocation,
    );
    assert.deepEqual(
      actual,
      await withoutAncestor.computePartitionStatistics(),
    );
  },
);

test(
  'recomputes when manifest rewrites replace the entire incremental baseline',
  async (t) => {
    let table = await createTable(t);
    for (let id = 0; id < 5; id++) {
      table = await table.append([{ id: BigInt(id), region: `region-${id}` }]);
    }
    table = await table.writePartitionStatistics({ format: 'avro' });
    const statisticsPath =
      table.metadata['partition-statistics'][0]['statistics-path'];
    table = await table.rewriteManifests({ targetSizeBytes: 1 });

    const reads = [];
    const metadataOnly = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata),
      table.metadataLocation,
      {
        async read(path, signal) {
          reads.push(path);
          return localFileIO.read(path, signal);
        },
      },
    );
    const actual = await metadataOnly.computePartitionStatistics();
    assert.ok(!reads.includes(statisticsPath));

    const withoutAncestor = IcebergTable.fromMetadataJson(
      stringifyIcebergJson({
        ...table.metadata,
        'partition-statistics': [],
      }),
      table.metadataLocation,
    );
    assert.deepEqual(
      actual,
      await withoutAncestor.computePartitionStatistics(),
    );
  },
);

for (const format of ['avro', 'parquet']) {
  test(
    'partition statistics can filter on unprojected fields and ' +
      'project nested partitions in ' +
      `${format}`,
    async (t) => {
      const initial = await createTable(t);
      const appended = await initial.append([
        { id: 1n, region: 'north' },
        { id: 2n, region: 'south' },
        { id: 3n, region: 'north' },
      ]);
      const registered = await appended.writePartitionStatistics({ format });
      const columns = [['partition', 'region']];
      const where = { op: 'gt', column: 'data_record_count', value: 1n };
      assert.deepEqual(
        await Array.fromAsync(
          registered.scanPartitionStatistics({ columns, where }),
        ),
        [{ partition: { region: 'north' } }],
      );
      assert.deepEqual(
        await Array.fromAsync(
          registered.scanPartitionStatistics({ columns: [], where }),
        ),
        [{}],
      );
      await assert.rejects(
        registered.scanPartitionStatistics({ columns: ['missing'] }).next(),
        /Unknown column/,
      );
      assert.equal((await registered.readPartitionStatistics()).length, 2);
    },
  );
}
