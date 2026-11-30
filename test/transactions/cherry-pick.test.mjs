import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import {
  EntryStatus,
  FileContent,
  encodeManifest,
} from '../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { loadManifest } from '../../dist/manifests/index.js';
import {
  stageSnapshot,
} from '../../dist/catalog/rest/transaction/stage-snapshot.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';
import {
  head,
  ids,
  latest,
  local,
  row,
  schema,
  spec,
} from './cherry-pick-fixture.mjs';

for (const formatVersion of [1, 2, 3]) {
  test(`publishes a staged v${formatVersion} append after main has moved`,
    async (t) => {
    let table = await local(t, { formatVersion });
    table = await table.append([row(1)]);
    const base = head(table);
    const staged = await table.append([row(2)], {
      stageOnly: true,
      wapId: 'ingest-2',
      format: 'avro',
    });
    const source = latest(staged)['snapshot-id'];
    assert.equal(head(staged), base);
    assert.deepEqual(
      staged.metadata['snapshot-log'],
      table.metadata['snapshot-log'],
    );
    assert.equal(latest(staged).summary['wap.id'], 'ingest-2');
    assert.deepEqual(await ids(staged, { snapshotId: source }), [1n, 2n]);
    const moved = await staged.append([row(3)]);
    const originalFiles = await readdir(join(moved.directory, 'data'));
    table = await staged.cherryPick(source);
    assert.equal(latest(table)['parent-snapshot-id'], head(moved));
    assert.notEqual(head(table), source);
    assert.equal(latest(table).summary['source-snapshot-id'], String(source));
    assert.equal(latest(table).summary['published-wap-id'], 'ingest-2');
    assert.deepEqual(await ids(table), [1n, 2n, 3n]);
    assert.deepEqual(
      await readdir(join(table.directory, 'data')),
      originalFiles,
    );
    if (formatVersion === 3) {
      const picked = (
        await Array.fromAsync(table.scan({ lineage: true }))
      ).find((row) => row.id === 2n);
      assert.equal(picked._row_id, 3n);
      assert.equal(picked._last_updated_sequence_number, 4n);
    }
    await assert.rejects(table.cherryPick(source), /already published on main/);
    const duplicate = await table.append([row(4)], {
      stageOnly: true,
      wapId: 'ingest-2',
    });
    await assert.rejects(
      duplicate.cherryPick(latest(duplicate)['snapshot-id']),
      /WAP ID ingest-2 is already published/,
    );
  });
}

for (const formatVersion of [2, 3]) {
  test(
    'replays explicit and inherited data sequences independently in v' +
      `${formatVersion}`,
    async (t) => {
      let table = await local(t, {
        formatVersion,
        properties: { 'commit.manifest.min-count-to-merge': '2' },
      });
      table = await table.append([row(10)], { format: 'avro' });
      table = await table.deleteEqual(['id'], [{ id: 42n }], {
        format: 'avro',
      });
      const files = [];
      for (const [value, other] of [
        ['older', 43],
        ['new', 44],
      ]) {
        const path = join(table.directory, `${value}.avro`);
        await writeFile(
          path,
          encodeRows(table.schema, [row(42, value), row(other, value)]),
        );
        files.push(await table.describeDataFile(path));
      }
      const [older, ordinary] = files;
      const metadata = structuredClone(table.metadata);
      const unpartitioned = { 'spec-id': 0, fields: [] };
      const parent = selectSnapshot(metadata);
      const { snapshot } = await stageSnapshot(localFileIO, metadata, parent, {
        groups: [
          {
            content: FileContent.Data,
            spec: unpartitioned,
            files: [older],
            dataSequenceNumber: 1n,
          },
          { content: FileContent.Data, spec: unpartitioned, files: [ordinary] },
        ],
        removed: [],
        summary: {
          operation: 'append',
          'added-data-files': '2',
          'added-records': '4',
        },
      });
      metadata['last-updated-ms'] = snapshot['timestamp-ms'];
      metadata['last-sequence-number'] = snapshot['sequence-number'];
      if (formatVersion === 3) {
        metadata['next-row-id'] =
          snapshot['first-row-id'] + snapshot['added-rows'];
      }
      metadata.snapshots.push(snapshot);
      await writeFile(
        new URL(table.metadataLocation),
        stringifyIcebergJson(metadata),
      );
      table = await LocalTable.open(table.directory);

      const staged = snapshot['snapshot-id'];
      const stagedManifests = (
        await loadSnapshotManifests(localFileIO, snapshot, metadata)
      ).filter(
        (manifest) =>
          manifest.content === FileContent.Data &&
          manifest.snapshotId === staged,
      );
      assert.equal(stagedManifests.length, 1);
      assert.deepEqual(await ids(table, { snapshotId: staged }), [
        10n,
        42n,
        43n,
        44n,
      ]);
      table = await table.append([row(100)], { format: 'avro' });
      const previous = head(table);
      const nextRowId = table.metadata['next-row-id'];
      table = await table.cherryPick(staged);
      const committed = latest(table);
      const sequence = committed['sequence-number'];
      assert.equal(committed['parent-snapshot-id'], previous);
      assert.deepEqual(await ids(table), [10n, 42n, 43n, 44n, 100n]);
      assert.deepEqual(await ids(table, { snapshotId: staged }), [
        10n,
        42n,
        43n,
        44n,
      ]);
      const tasks = new Map(
        (await table.planFiles()).map((task) => [task.file.path, task]),
      );
      const oldTask = tasks.get(older.path);
      const newTask = tasks.get(ordinary.path);
      assert.equal(oldTask.dataSequenceNumber, 1n);
      assert.equal(newTask.dataSequenceNumber, sequence);
      assert.equal(oldTask.fileSequenceNumber, sequence);
      assert.equal(newTask.fileSequenceNumber, sequence);
      if (formatVersion === 3) {
        const lineage = await Array.fromAsync(table.scan({ lineage: true }));
        const survivor = lineage.find((row) => row.id === 43n);
        const fresh = lineage.find((row) => row.id === 42n);
        assert.equal(committed['first-row-id'], nextRowId);
        assert.equal(survivor._row_id, oldTask.file.firstRowId + 1n);
        assert.equal(survivor._last_updated_sequence_number, 1n);
        assert.equal(fresh._row_id, newTask.file.firstRowId);
        assert.equal(fresh._last_updated_sequence_number, sequence);
      }
    },
  );
}

test(
  'publishes an initial staged snapshot and a direct-child delete by moving main',
  async (t) => {
    let table = await local(t, {
      formatVersion: 3,
      properties: { 'write.delete.mode': 'merge-on-read' },
    });
    await assert.rejects(
      table.append([row(1)], { wapId: 'needs-stage' }),
      /staged write/,
    );
    table = await table.append([row(1), row(2)], {
      stageOnly: true,
      wapId: 'initial',
    });
    const source = latest(table)['snapshot-id'];
    assert.equal(selectSnapshot(table.metadata), undefined);
    table = await table.cherryPick(source);
    assert.equal(head(table), source);
    assert.equal(table.metadata.snapshots.length, 1);
    table = await table.setRef('audit', source);
    table = await table.deleteWhere(
      { op: 'eq', column: 'id', value: 1n },
      { branch: 'audit' },
    );
    const stagedDelete = latest(table)['snapshot-id'];
    assert.equal(latest(table).summary.operation, 'delete');
    const published = await table.cherryPick(stagedDelete);
    assert.equal(head(published), stagedDelete);
    assert.deepEqual(await ids(published), [2n]);
    assert.equal(published.metadata.snapshots.length, 2);
    const advanced = await published.rollback(source);
    const diverged = await advanced.append([row(3)]);
    await assert.rejects(
      diverged.cherryPick(stagedDelete),
      /requires a fast-forward/,
    );
  },
);

async function writeStagedManifests(root, sourceRows) {
  const imports = [];
  for (const [source, value] of sourceRows) {
    const data = pathToFileURL(join(root, `external-${value.id}.avro`)).href;
    const bytes = encodeRows(source, [value]);
    await writeFile(new URL(data), bytes);
    const file = {
      content: FileContent.Data,
      path: data,
      format: 'AVRO',
      partition: { region: value.region },
      fileSize: BigInt(bytes.length),
      recordCount: 1n,
    };
    const manifest = join(root, `manifest-${value.id}.avro`);
    await writeFile(
      manifest,
      encodeManifest({ version: 2, schema: source, spec, content: 0 }, [
        {
          status: EntryStatus.Added,
          snapshotId: null,
          dataSequenceNumber: null,
          fileSequenceNumber: null,
          file,
        },
      ]),
    );
    imports.push({ source, manifest, file });
  }
  return imports;
}

test(
  'replays staged files with distinct historical layouts for the same partition spec',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-cherry-pick-layouts-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const narrow = {
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], type: 'int' }],
    };
    const directory = join(root, 'table');
    let table = await LocalTable.create(directory, narrow, {
      formatVersion: 3,
      partitionSpec: spec,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    const wide = 3_000_000_000n;
    table = await table.append([row(1, 7)]);
    table = await table.updateSchema({
      ...narrow,
      fields: [narrow.fields[0], { ...narrow.fields[1], type: 'long' }],
    });
    const promoted = table.schema;
    table = await table.append([row(2, wide)]);
    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema({
      ...schema,
      fields: schema.fields.slice(0, 1),
    });
    table = await table.append([{ id: 3n }]);
    table = await table.expireSnapshots({
      olderThan: Number.MAX_SAFE_INTEGER,
      retainLast: 1,
    });
    const metadata = structuredClone(table.metadata);
    metadata.schemas = metadata.schemas.filter(
      (item) => item['schema-id'] === metadata['current-schema-id'],
    );
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(directory);

    const imports = await writeStagedManifests(root, [
      [narrow, row(4, 7)],
      [promoted, row(5, wide)],
    ]);
    table = await table.appendManifests(
      imports.map((item) => item.manifest),
      { stageOnly: true },
    );
    const staged = latest(table)['snapshot-id'];
    assert.deepEqual(await ids(table, { snapshotId: staged }), [
      1n,
      2n,
      3n,
      4n,
      5n,
    ]);
    table = await table.append([{ id: 6n }]);
    const parent = head(table);
    const firstRowId = table.metadata['next-row-id'];
    table = await table.cherryPick(staged);
    const committed = latest(table);
    assert.notEqual(head(table), staged);
    assert.equal(committed['parent-snapshot-id'], parent);
    assert.equal(committed['first-row-id'], firstRowId);
    assert.equal(committed['added-rows'], 2n);
    assert.equal(committed.summary['source-snapshot-id'], String(staged));
    assert.deepEqual(await ids(table), [1n, 2n, 3n, 4n, 5n, 6n]);
    assert.deepEqual(await ids(table, { snapshotId: parent }), [
      1n,
      2n,
      3n,
      6n,
    ]);
    assert.deepEqual(
      await ids(table, {
        where: { op: 'eq', column: ['_partition', 'region'], value: wide },
      }),
      [2n, 5n],
    );

    const manifests = (
      await loadSnapshotManifests(localFileIO, committed, table.metadata)
    ).filter((manifest) => manifest.snapshotId === committed['snapshot-id']);
    assert.equal(manifests.length, 2);
    for (const [index, manifest] of manifests.entries()) {
      const { source, file } = imports[index];
      const {
        entries: [entry],
        historicalLayout,
      } = await loadManifest(localFileIO, manifest, spec, table.metadata);
      assert.equal(historicalLayout.schema['schema-id'], source['schema-id']);
      assert.equal(historicalLayout.types.get('region'), source.fields[1].type);
      assert.equal(entry.file.path, file.path);
      assert.deepEqual(entry.file.partition, file.partition);
      assert.equal(entry.file.firstRowId, firstRowId + BigInt(index));
      assert.equal(entry.dataSequenceNumber, committed['sequence-number']);
      assert.equal(entry.fileSequenceNumber, committed['sequence-number']);
    }
    const replayed = (await Array.fromAsync(table.scan({ lineage: true })))
      .filter(({ id }) => id === 4n || id === 5n)
      .sort((a, b) => Number(a.id - b.id));
    assert.deepEqual(
      replayed.map((row) => [row._row_id, row._last_updated_sequence_number]),
      [
        [firstRowId, committed['sequence-number']],
        [firstRowId + 1n, committed['sequence-number']],
      ],
    );
  },
);
