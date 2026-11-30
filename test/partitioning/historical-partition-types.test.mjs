import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileTask } from '../scans/scan-task-fixture.mjs';
import { decodeAvro } from '../../dist/entrypoints/avro.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';
import {
  first,
  markUnfamiliar,
  partitionSpec,
  schema,
  second,
  survivor,
} from './transform-compat-fixture.mjs';

test('prunes bucket partitions after an int-to-long promotion', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-promoted-bucket-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const definition = { ...schema, fields: [schema.fields[0]] };
  let table = await LocalTable.create(root, definition, {
    partitionSpec: {
      'spec-id': 0,
      fields: [{
        'source-id': 1, 'field-id': 1000, name: 'bucket',
        transform: 'bucket[128]',
      }],
    },
    properties: { 'write.metadata.metrics.default': 'none' },
  });
  table = await table.append([{ id: 1 }]);
  table = await table.append([{ id: 2 }]);
  table = await table.updateSchema({
    ...definition,
    fields: [{ ...definition.fields[0], type: 'long' }],
  });
  table = await table.append([{ id: 3n }]);

  for (const id of [1n, 3n]) {
    const where = { op: 'eq', column: 'id', value: id };
    assert.equal((await table.planFiles({ where })).length, 1);
    assert.deepEqual(await Array.fromAsync(table.scan({ where })), [{ id }]);
  }
});

test(
  'historical manifest rewrites keep separate stored types after a partition source promotion',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-historical-manifest-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const typed = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 4, name: 'amount', type: 'decimal(12,2)', required: false },
        { id: 5, name: 'occurred', type: 'timestamptz_ns', required: false },
      ],
    };
    const spec = {
      'spec-id': 0,
      fields: ['id', 'amount', 'occurred'].map((name, offset) => ({
        'source-id': [1, 4, 5][offset],
        'field-id': 1000 + offset,
        name: name + '_key',
        transform: 'identity',
      })),
    };
    let table = await LocalTable.create(dir, typed, {
      formatVersion: 3,
      partitionSpec: spec,
    });
    const first = {
      id: 7,
      region: 1n,
      zone: null,
      amount: '-123456789.01',
      occurred: -12345678901n,
    };
    table = await table.append([first], { format: 'avro' });
    table = await table.updateSchema({
      ...typed,
      fields: typed.fields.map((field) =>
        field.id === 1 ? { ...field, type: 'long' } : field,
      ),
    });
    const second = {
      ...first,
      id: 9_007_199_254_740_997n,
      amount: null,
      occurred: 12345678901n,
    };
    table = await table.append([second]);

    const metadata = structuredClone(table.metadata);
    for (const field of metadata['partition-specs'][0].fields) {
      field.transform = 'copied_' + field.name;
    }
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(dir);
    const fileTasks = async (current) =>
      (await current.planFiles())
        .map(fileTask)
        .sort((a, b) => a.file.path.localeCompare(b.file.path));
    const storedTypes = async (current) => {
      const metadata = structuredClone(current.metadata);
      const manifests = await loadSnapshotManifests(
        localFileIO,
        selectSnapshot(metadata),
        metadata,
      );
      return Promise.all(
        manifests.map(async (manifest) => {
          const { schema } = decodeAvro(await localFileIO.read(manifest.path));
          return schema.fields
            .find((field) => field['field-id'] === 2)
            .type.fields.find((field) => field['field-id'] === 102)
            .type.fields.map((field) => field.type[1]);
        }),
      );
    };
    const layouts = await storedTypes(table);
    assert.deepEqual(layouts.map((tuple) => tuple[0]).sort(), ['int', 'long']);
    assert.equal(layouts[0][1].logicalType, 'decimal');
    assert.equal(layouts[0][2].logicalType, 'timestamp-nanos');
    assert.equal(layouts[0][2]['adjust-to-utc'], true);
    const tasks = await fileTasks(table);
    const rewritten = await table.rewriteManifests();
    assert.notEqual(
      rewritten.metadata['current-snapshot-id'],
      table.metadata['current-snapshot-id'],
    );
    assert.deepEqual(await storedTypes(rewritten), layouts);
    assert.deepEqual(await fileTasks(rewritten), tasks);
    assert.deepEqual(
      (await Array.fromAsync(rewritten.scan())).sort((a, b) =>
        a.id < b.id ? -1 : 1,
      ),
      [{ ...first, id: BigInt(first.id) }, second],
    );
    const statistics = await rewritten.computePartitionStatistics();
    assert.deepEqual(
      statistics.map((stats) => stats.partition),
      [
        { id_key: 7n, amount_key: first.amount, occurred_key: first.occurred },
        { id_key: second.id, amount_key: null, occurred_key: second.occurred },
      ],
    );
    for (const format of ['avro', 'parquet']) {
      const saved = await rewritten
        .refresh()
        .then((current) => current.writePartitionStatistics({ format }));
      assert.deepEqual(await saved.readPartitionStatistics(), statistics);
    }
  },
);

test(
  'automatic merging keeps incompatible stored layouts of an unfamiliar spec separate',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-historical-auto-merge-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const spec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 1,
          'field-id': 1000,
          name: 'id_key',
          transform: 'identity',
        },
      ],
    };
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      partitionSpec: spec,
      properties: {
        'commit.manifest-merge.enabled': 'false',
        'commit.manifest.min-count-to-merge': '2',
      },
    });
    table = await table.append([{ ...survivor, id: 7 }]);
    table = await table.append([{ ...survivor, id: 8 }]);
    table = await table.updateSchema({
      ...schema,
      fields: schema.fields.map((field) =>
        field.id === 1 ? { ...field, type: 'long' } : field,
      ),
    });
    table = await table.append([{ ...survivor, id: first }]);
    const metadata = structuredClone(table.metadata);
    metadata['partition-specs'][0].fields[0].transform = 'custom_id';
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(dir);
    table = await table.updatePartitionSpec([]);
    table = await table.updateProperties({
      'commit.manifest-merge.enabled': 'true',
    });
    table = await table.append([{ ...survivor, id: second }]);
    const manifests = await loadSnapshotManifests(
      localFileIO,
      selectSnapshot(table.metadata),
      table.metadata,
    );
    const historical = manifests.filter(
      (manifest) => manifest.partitionSpecId === 0,
    );
    assert.equal(historical.length, 2);
    const layouts = await Promise.all(
      historical.map(async (manifest) => {
        const decoded = decodeAvro(await localFileIO.read(manifest.path));
        const dataFile = decoded.schema.fields.find(
          (field) => field['field-id'] === 2,
        );
        const content = dataFile.type.fields.find(
          (field) => field['field-id'] === 102,
        );
        return [
          content.type.fields[0].type[1],
          manifest.addedFilesCount + manifest.existingFilesCount,
        ];
      }),
    );
    assert.deepEqual(
      layouts.sort((left, right) => left[0].localeCompare(right[0])),
      [
        ['int', 2],
        ['long', 1],
      ],
    );
    const rows = await Array.fromAsync(
      table.scan({ columns: ['id'], lineage: true }),
    );
    assert.deepEqual(
      rows
        .sort((a, b) => (a.id < b.id ? -1 : 1))
        .map((row) => [row.id, row._row_id]),
      [
        [7n, 0n],
        [8n, 1n],
        [first, 2n],
        [second, 3n],
      ],
    );
  },
);

test(
  'statistics recover retired partition fields from retained manifests or registered files',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-transform-statistics-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      partitionSpec,
    });
    table = await table.append([survivor]);
    table = await table.updatePartitionSpec([]);
    table = await table.compact({ selection: { rewriteAll: true } });
    table = await table.rewriteManifests();
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(markUnfamiliar(table.metadata)),
    );
    table = await LocalTable.open(dir);
    const expected = await table.computePartitionStatistics();
    assert.equal(expected.length, 1);
    assert.deepEqual(expected[0].partition, {
      region_key: null,
      zone_key: null,
    });
    table = await table.writePartitionStatistics({ format: 'avro' });
    assert.deepEqual(await table.readPartitionStatistics(), expected);

    const cutoff = Date.now() + 60_000;
    table = await table.expireSnapshots({
      olderThan: cutoff,
      now: cutoff,
      retainLast: 1,
    });
    assert.equal(table.metadata.snapshots.length, 1);
    assert.deepEqual(await table.readPartitionStatistics(), expected);
    const afterExpiration = expected.map((stats) => ({
      ...stats,
      last_updated_at: null,
      last_updated_snapshot_id: null,
    }));
    assert.deepEqual(await table.computePartitionStatistics(), afterExpiration);
    table = await table.writePartitionStatistics({ format: 'parquet' });
    assert.deepEqual(await table.readPartitionStatistics(), afterExpiration);

    const metadata = structuredClone(table.metadata);
    metadata['partition-statistics'] = [];
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(dir);
    assert.deepEqual(await table.computePartitionStatistics(), afterExpiration);
    await assert.rejects(
      table.writePartitionStatistics(),
      /Cannot determine stored type of partition field ID 1000/,
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
  },
);
