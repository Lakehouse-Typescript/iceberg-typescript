import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { RestCatalog, stringifyIcebergJson } from '../../dist/index.js';
import {
  first,
  markUnfamiliar,
  partitionSpec,
  schema,
  second,
  sortOrder,
  survivor,
} from './transform-compat-fixture.mjs';

test(
  'v3 maintenance retains unfamiliar partition values, delete scope, and row lineage',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-transform-compat-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      partitionSpec,
      sortOrder,
    });
    table = await table.append([{ ...survivor, region: first }, survivor]);
    table = await table.deleteEqual(['id'], [{ ...survivor, region: first }], {
      partitionSpec: 'current',
    });
    const metadata = markUnfamiliar(table.metadata);
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(dir);
    assert.deepEqual(
      table.metadata['partition-specs'][0].fields[0]['source-ids'],
      [2, 1],
    );
    assert.deepEqual(
      table.metadata['sort-orders'].find((order) => order['order-id'] === 1)
        .fields[0]['source-ids'],
      [1, 2],
    );
    const tasks = await table.planFiles({
      where: { op: 'not-null', column: 'region' },
    });
    assert.equal(tasks.length, 2);
    assert.deepEqual(
      tasks
        .find((task) => task.file.partition.region_key === first)
        .deletes.map((item) => item.file.partition),
      [{ region_key: first, zone_key: null }],
    );
    assert.deepEqual(
      tasks.find((task) => task.file.partition.region_key === second).deletes,
      [],
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), [survivor]);

    const contentFile = ({ file, specId }, keyed) => ({
      'spec-id': specId,
      'file-path': file.path,
      'file-format': file.format.toLowerCase(),
      'file-size-in-bytes': file.fileSize,
      'record-count': file.recordCount,
      content: file.equalityIds ? 'equality-deletes' : 'data',
      ...(file.equalityIds && { 'equality-ids': file.equalityIds }),
      partition: keyed
        ? { 1000: file.partition.region_key }
        : [file.partition.region_key, file.partition.zone_key],
    });
    const deleteFile = tasks.find((task) => task.deletes.length).deletes[0];
    const endpoint = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      fetch: async (url) =>
        new Response(
          stringifyIcebergJson(
            (() => {
              if (url.pathname === '/v1/config') {
                return {
                  endpoints: [
                    'POST ' +
                      '/v1/{prefix}/namespaces/{namespace}/tables/{table}/pla' +
                      'n',
                  ],
                };
              }
              if (url.pathname.endsWith('/plan')) {
                return {
                  status: 'completed',
                  'delete-files': [contentFile(deleteFile, false)],
                  'file-scan-tasks': tasks.map((task) => ({
                    'data-file': contentFile(
                      task,
                      task.file.partition.region_key === second,
                    ),
                    'delete-file-references': task.deletes.length ? [0] : [],
                  })),
                };
              }
              return { metadata, 'metadata-location': table.metadataLocation };
            })(),
          ),
        ),
    });
    const identifier = { namespace: ['ns'], name: 'events' };
    const plan = await endpoint.planTableScan(identifier);
    assert.deepEqual(
      plan.tasks.find((task) => task.file.partition.region_key === second).file
        .partition,
      { region_key: second, zone_key: null },
    );
    assert.deepEqual(
      await Array.fromAsync(
        endpoint.scan(identifier, {
          where: { op: 'eq', column: 'region', value: second },
        }),
      ),
      [survivor],
    );

    await assert.rejects(
      table.append([survivor]),
      /Unsupported partition or sort transform custom_region\[2\]/,
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    const beforeRewrite = await Array.fromAsync(table.scan({ lineage: true }));
    const totals = await table.computePartitionStatistics({ exact: true });
    assert.deepEqual(
      totals.map((row) => [row.partition.region_key, row.total_record_count]),
      [
        [first, 0n],
        [second, 1n],
      ],
    );
    const rewritesFrom = table.metadata['current-snapshot-id'];
    table = await table.rewriteManifests();
    assert.notEqual(table.metadata['current-snapshot-id'], rewritesFrom);
    assert.deepEqual(
      await Array.fromAsync(table.scan({ lineage: true })),
      beforeRewrite,
    );
    assert.deepEqual(
      (await table.planFiles())
        .find((task) => task.file.partition.region_key === first)
        .deletes.map((item) => item.file.partition),
      [{ region_key: first, zone_key: null }],
    );
    const promoted = {
      ...schema,
      fields: schema.fields.map((field) =>
        field.id === 1 ? { ...field, type: 'long' } : field,
      ),
    };
    await assert.rejects(
      table.updateSchema(promoted),
      /used by unknown partition transform/,
    );
    const renamed = {
      ...schema,
      fields: schema.fields.map((field) =>
        field.id === 2 ? { ...field, name: 'market' } : field,
      ),
    };
    table = await table.updateSchema(renamed);
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      { id: 1, market: second, zone: null },
    ]);
    table = await table.updatePartitionSpec([]);
    await assert.rejects(
      table.append(
        [{ id: 2, market: second, zone: null }], { sortedInput: true },
      ),
      /Unsupported partition or sort transform custom_order/,
    );
    table = await table.updateSortOrder([]);
    table = await table.setRef(
      'replacement',
      table.metadata['current-snapshot-id'],
    );
    const replacement = { id: 3, market: first, zone: null };
    table = await table.replacePartitions([replacement], {
      branch: 'replacement',
    });
    assert.deepEqual(
      await Array.fromAsync(table.scan({ ref: 'replacement' })),
      [replacement],
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      { id: 1, market: second, zone: null },
    ]);
    table = await table.append([{ id: 2, market: second, zone: null }]);
    const beforeCompact = table.metadata['current-snapshot-id'];
    const before = (await Array.fromAsync(table.scan({ lineage: true }))).sort(
      (a, b) => a.id - b.id,
    );
    table = await table.compact({ selection: { rewriteAll: true } });
    assert.notEqual(table.metadata['current-snapshot-id'], beforeCompact);
    const compacted = await table.planFiles();
    assert.equal(compacted.length, 1);
    assert.equal(compacted[0].specId, table.metadata['default-spec-id']);
    assert.equal(compacted[0].deletes.length, 0);
    assert.deepEqual(
      before.map((row) => row.id),
      [1, 2],
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ lineage: true }))).sort(
        (a, b) => a.id - b.id,
      ),
      before,
    );
    assert.deepEqual(
      (
        await Array.fromAsync(
          table.scan({ snapshotId: beforeCompact, lineage: true }),
        )
      ).sort((a, b) => a.id - b.id),
      before,
    );
  },
);

test(
  'position deletes cannot write new files under an unfamiliar partition transform',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-unknown-delete-transform-'),
    );
    t.after(() => rm(root, { force: true, recursive: true }));
    for (const version of [2, 3]) {
      let table = await LocalTable.create(join(root, String(version)), schema, {
        formatVersion: 2,
        partitionSpec,
        properties: { 'commit.manifest-merge.enabled': 'false' },
      });
      const rows = [1, 2, 3].map((id) => ({ ...survivor, id }));
      table = await table.append(rows);
      const [{ file }] = await table.planFiles();
      table = await table.deletePositions([{ path: file.path, position: 0n }]);
      if (version === 3) {
        table = await table.upgrade(3);
      }
      const metadata = structuredClone(table.metadata);
      metadata['partition-specs'][0].fields[0].transform = 'custom_region[2]';
      await writeFile(
        new URL(table.metadataLocation),
        stringifyIcebergJson(metadata),
      );
      table = await LocalTable.open(table.directory);
      const expected = rows.slice(1);
      assert.deepEqual(await Array.fromAsync(table.scan()), expected);
      const unsupported = new RegExp(
        'unknown partition transform|unsupported partition or sort ' +
          'transform|unfamiliar transforms',
        'i',
      );
      await assert.rejects(
        table.deletePositions([{ path: file.path, position: 1n }]),
        unsupported,
      );
      await assert.rejects(
        table.rewritePositionDeleteFiles({ selection: { rewriteAll: true } }),
        unsupported,
      );
      assert.equal(
        (await table.refresh()).metadataLocation,
        table.metadataLocation,
      );
      assert.deepEqual(
        await Array.fromAsync((await table.rewriteManifests()).scan()),
        expected,
      );
    }
  },
);
