import assert from 'node:assert/strict';
import { readFile, readdir, writeFile } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { decodeInternalAvro, encodeAvro } from
  '../../../dist/avro/container/index.js';
import { EntryStatus, encodeManifest } from
  '../../../dist/entrypoints/manifests.js';
import { encodeRows } from '../../../dist/entrypoints/avro.js';
import { selectSnapshot } from '../../../dist/entrypoints/metadata.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { loadSnapshotManifests } from
  '../../../dist/manifests/snapshot-manifests.js';
import {
  fixtureEncryption, fixtureMasterKeyId,
} from '../../encryption/encryption-fixture.mjs';
import { temporaryDirectory } from '../../runtime/test-files.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function withoutSchemaId(bytes) {
  const { schema, records, metadata } = decodeInternalAvro(bytes);
  const attributes = Object.fromEntries(Object.entries(metadata)
    .filter(([key]) => !key.startsWith('avro.') && key !== 'schema-id')
    .map(([key, value]) => [key, value.toString('utf8')]));
  return encodeAvro(schema, records, attributes);
}

async function manifests(table, encryption) {
  return loadSnapshotManifests(
    localFileIO, selectSnapshot(table.metadata), table.metadata, encryption,
  );
}

for (const version of [1, 2, 3]) {
  test(`merges imported v${version} manifests and respects the opt-out`,
    async (t) => {
      const root = await temporaryDirectory(t, 'iceberg-import-merge-');
      let donor = await LocalTable.create(join(root, 'donor'), schema, {
        formatVersion: version,
      });
      donor = await donor.append([{ id: 2n }], { format: 'avro' });
      const [{ file: first }] = await donor.planFiles();
      donor = await donor.append([{ id: 3n }], { format: 'avro' });
      const { file: second } = (await donor.planFiles())
        .find(({ file }) => file.path !== first.path);
      const sources = [];
      for (const [index, file] of [first, second].entries()) {
        const path = pathToFileURL(join(root, `source-${index}.avro`)).href;
        let bytes = encodeManifest({
          version, schema, spec: donor.spec(), content: 0,
        }, [{
          status: EntryStatus.Added,
          snapshotId: version === 1 ? -1n : null,
          dataSequenceNumber: version > 1 && index === 0 ? 1n : null,
          fileSequenceNumber: null,
          file: { ...file, firstRowId: null },
        }]);
        // Missing schema IDs require a staged copy on import.
        if (version > 1 && index === 1) {
          bytes = withoutSchemaId(bytes);
        }
        await writeFile(new URL(path), bytes);
        sources.push({ path, bytes });
      }

      const modes = [
        ['enabled', true], ['disabled', false],
        ...(version === 3 ? [['encrypted', true, fixtureEncryption]] : []),
      ];
      for (const [name, enabled, encryption] of modes) {
        let table = await LocalTable.create(
          join(root, name), schema, {
            formatVersion: version,
            properties: {
              'commit.manifest.min-count-to-merge': '2',
              ...(!enabled && { 'commit.manifest-merge.enabled': 'false' }),
              ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
            },
          },
        );
        table = await table.append([{ id: 1n }], {
          format: 'avro', encryption,
        });
        const before = selectSnapshot(table.metadata)['snapshot-id'];
        const seed = version === 3
          ? (await Array.fromAsync(table.scan({
              lineage: true, encryption,
            })))[0]
          : undefined;
        table = await table.appendManifests(
          sources.map(({ path }) => path), { encryption },
        );
        const list = await manifests(table, encryption);
        assert.ok(enabled ? list.length < 3 : list.length === 3);
        if (version > 1) {
          assert.equal(list.some(({ path }) => path === sources[0].path),
            !enabled);
          const tasks = new Map((await table.planFiles({ encryption }))
            .map((task) => [task.file.path, task]));
          assert.equal(tasks.get(first.path).dataSequenceNumber, 1n);
          assert.equal(tasks.get(first.path).fileSequenceNumber, 2n);
          assert.equal(tasks.get(second.path).dataSequenceNumber, 2n);
          assert.equal(tasks.get(second.path).fileSequenceNumber, 2n);
        }
        const rows = (await Array.fromAsync(table.scan({
          lineage: version === 3, encryption,
        }))).sort((a, b) => Number(a.id - b.id));
        assert.deepEqual(rows.map(({ id }) => id), [1n, 2n, 3n]);
        assert.deepEqual(
          await Array.fromAsync(table.scan({ snapshotId: before, encryption })),
          [{ id: 1n }],
        );
        const appended = await Array.fromAsync(table.scanAppends({
          fromSnapshotExclusive: before, encryption,
        }));
        assert.deepEqual(appended.map(({ id }) => id).sort(), [2n, 3n]);
        if (version === 3) {
          assert.equal(rows[0]._row_id, seed._row_id);
          assert.equal(new Set(rows.map((row) => row._row_id)).size, 3);
          assert.ok(rows.every((row) => typeof row._row_id === 'bigint'));
          assert.deepEqual(rows.map((row) => row._last_updated_sequence_number),
            [1n, 1n, 2n]);
        }
        for (const { path, bytes } of sources) {
          assert.deepEqual(await readFile(new URL(path)), bytes);
        }
      }
    });
}

test('merges imported manifests with retired partition source types',
  async (t) => {
    const root = await temporaryDirectory(t, 'iceberg-import-layouts-');
    const narrow = {
      ...schema,
      fields: [...schema.fields, {
        id: 2, name: 'region', type: 'int', required: true,
      }],
    };
    const spec = {
      'spec-id': 0,
      fields: [{
        'source-id': 2, 'field-id': 1000, name: 'region',
        transform: 'identity',
      }],
    };
    let table = await LocalTable.create(join(root, 'table'), narrow, {
      formatVersion: 3, partitionSpec: spec,
      properties: { 'commit.manifest.min-count-to-merge': '2' },
    });
    table = await table.append([{ id: 1n, region: 7 }]);
    table = await table.updateSchema({
      ...narrow,
      fields: [narrow.fields[0], { ...narrow.fields[1], type: 'long' }],
    });
    const wide = table.schema;
    table = await table.append([{ id: 2n, region: 3_000_000_000n }]);
    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema(schema);
    table = await table.append([{ id: 3n }]);
    const before = await Array.fromAsync(table.scan({ lineage: true }));
    const sources = [];
    for (const [id, source, region] of [
      [4n, narrow, 8], [5n, narrow, 9], [6n, wide, 3_000_000_001n],
    ]) {
      const file = pathToFileURL(join(root, `data-${id}.avro`)).href;
      const bytes = encodeRows(source, [{ id, region }]);
      await writeFile(new URL(file), bytes);
      const path = pathToFileURL(join(root, `manifest-${id}.avro`)).href;
      const manifest = encodeManifest({ version: 2, schema: source,
        spec, content: 0 }, [{
        status: EntryStatus.Added, snapshotId: null,
        dataSequenceNumber: null, fileSequenceNumber: null,
        file: {
          path: file, format: 'AVRO', content: 0, partition: { region },
          recordCount: 1n, fileSize: BigInt(bytes.length),
        },
      }]);
      await writeFile(new URL(path), manifest);
      sources.push({ path, manifest, file });
    }
    table = await table.appendManifests(sources.map(({ path }) => path));
    const list = await manifests(table);
    assert.ok(!list.some(({ path }) => path === sources[0].path));
    assert.ok(!list.some(({ path }) => path === sources[1].path));
    const tasks = new Map((await table.planFiles())
      .map(({ file }) => [file.path, file.partition.region]));
    assert.deepEqual(sources.map(({ file }) => tasks.get(file)),
      [8, 9, 3_000_000_001n]);
    const rows = await Array.fromAsync(table.scan({ lineage: true }));
    assert.deepEqual(rows.map(({ id }) => id).sort(),
      [1n, 2n, 3n, 4n, 5n, 6n]);
    for (const row of before) {
      assert.equal(rows.find(({ id }) => id === row.id)._row_id, row._row_id);
    }
    for (const { path, manifest } of sources) {
      assert.deepEqual(await readFile(new URL(path)), manifest);
    }
  });

test('replans imported merges after a concurrent append', async (t) => {
  const root = await temporaryDirectory(t, 'iceberg-import-retry-');
  let table = await LocalTable.create(join(root, 'table'), schema, {
    formatVersion: 3,
    properties: { 'commit.manifest.min-count-to-merge': '2' },
  });
  table = await table.append([{ id: 1n }]);
  const data = pathToFileURL(join(root, 'data.avro')).href;
  const bytes = encodeRows(schema, [{ id: 3n }]);
  await writeFile(new URL(data), bytes);
  const source = pathToFileURL(join(root, 'source.avro')).href;
  const manifest = withoutSchemaId(encodeManifest({
    version: 3, schema, spec: table.spec(), content: 0,
  }, [{
    status: EntryStatus.Added, snapshotId: null,
    dataSequenceNumber: null, fileSequenceNumber: null,
    file: {
      path: data, format: 'AVRO', content: 0, partition: {},
      recordCount: 1n, fileSize: BigInt(bytes.length),
    },
  }]));
  await writeFile(new URL(source), manifest);
  let concurrent;
  const racing = (async function* () {
    yield source;
    concurrent = await table.append([{ id: 2n }]);
  })();
  table = await table.appendManifests(racing, { retries: 1 });
  const snapshot = selectSnapshot(table.metadata);
  assert.equal(snapshot['parent-snapshot-id'],
    concurrent.metadata['current-snapshot-id']);
  const task = (await table.planFiles()).find(({ file }) => file.path === data);
  assert.equal(task.dataSequenceNumber, snapshot['sequence-number']);
  assert.equal(task.fileSequenceNumber, snapshot['sequence-number']);
  assert.deepEqual((await Array.fromAsync(table.scan({ lineage: true })))
    .map(({ id }) => id).sort(), [1n, 2n, 3n]);
  assert.deepEqual(await readFile(new URL(source)), manifest);
  const referenced = new Set();
  for (const snapshot of table.metadata.snapshots) {
    for (const { path } of await loadSnapshotManifests(
      localFileIO, snapshot, table.metadata,
    )) {
      referenced.add(basename(fileURLToPath(path)));
    }
  }
  const stored = (await readdir(join(table.directory, 'metadata')))
    .filter((name) => name.endsWith('-m0.avro'));
  assert.deepEqual(new Set(stored), referenced);
});
