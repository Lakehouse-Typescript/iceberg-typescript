import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import {
  encodeManifest, encodeManifestList, EntryStatus, FileContent,
  readManifestList,
} from '../../dist/entrypoints/manifests.js';
import { encodeManifestEntries } from
  '../../dist/manifests/avro/write-entries.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { IcebergTable, stringifyIcebergJson } from '../../dist/index.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';
import {
  legacyManifest, useLegacyInlineSnapshot,
} from './legacy-manifest-spec-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: false },
  ],
};
const first = {
  'source-id': 1, 'field-id': 1000, name: 'id', transform: 'identity',
};
const evolved = [
  { ...first, transform: 'void' },
  { 'source-id': 2, name: 'region', transform: 'identity' },
];
const row = { id: 2n, region: 'west' };
const where = { op: 'eq', column: 'id', value: row.id };

async function create(t) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-legacy-manifest-spec-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return LocalTable.create(dir, schema, {
    formatVersion: 1, partitionSpec: { 'spec-id': 0, fields: [first] },
  });
}

test('rejects mixed field IDs when recovering a v1 inline partition spec',
  async (t) => {
    let table = await create(t);
    table = await table.updatePartitionSpec(evolved);
    table = await table.append([row], { format: 'avro' });
    const metadata = structuredClone(table.metadata);
    const snapshot = metadata.snapshots.at(-1);
    const [manifest] = await loadSnapshotManifests(localFileIO, snapshot);
    const spec = metadata['partition-specs'].at(-1);
    const inline = new URL('mixed-field-ids.avro', table.metadataLocation);
    const bytes = await readFile(new URL(manifest.path));
    const legacy = legacyManifest(bytes, spec, (index) => index === 0);
    await writeFile(inline, legacy);
    snapshot.manifests = [inline.href];
    delete snapshot['manifest-list'];
    delete metadata['partition-specs'];
    await writeFile(
      new URL(table.metadataLocation), stringifyIcebergJson(metadata),
    );
    const opened = await LocalTable.open(table.directory);
    await assert.rejects(opened.planFiles(), {
      icebergCode: 'INVALID_METADATA', message: /only some field IDs/,
    });
  });

test('resolves a v1 inline manifest using its evolved partition fields', async (t) => {
  let table = await create(t);
  table = await table.append([{ id: 1n, region: 'east' }], { format: 'avro' });
  table = await table.updatePartitionSpec(evolved);
  table = await table.append([row], { format: 'avro' });
  const spec = table.metadata['partition-specs'].at(-1);
  table = await useLegacyInlineSnapshot(table, spec);
  const snapshotId = table.metadata['current-snapshot-id'];

  const [task] = await table.planFiles({ where });
  assert.equal(task.specId, spec['spec-id']);
  assert.deepEqual(task.file.partition, { id: null, region: 'west' });
  assert.equal(await table.countRows({ where }), 1n);
  assert.deepEqual(await Array.fromAsync(table.scan({ where })), [row]);
  assert.deepEqual(await Array.fromAsync(table.scanAppends({ where })), [row]);

  const metadata = structuredClone(table.metadata);
  metadata['partition-specs'].push({ ...spec, 'spec-id': 9 });
  const ambiguous = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(metadata),
  );
  await assert.rejects(ambiguous.planFiles(), /Ambiguous partition spec/);

  table = await table.upgrade(2);
  table = await table.append([{ id: 3n, region: 'north' }], { format: 'avro' });
  assert.deepEqual(await Array.fromAsync(table.scan({ where })), [row]);
  assert.equal(await table.countRows(), 3n);
  assert.equal(await table.countRows({ snapshotId, where }), 1n);
  table = await table.deleteWhere(where);
  assert.deepEqual(await Array.fromAsync(table.scan({ where })), []);
  assert.equal(await table.countRows(), 2n);
  assert.deepEqual(await Array.fromAsync(table.scan({ snapshotId, where })), [
    row,
  ]);
});

test('recovers a previously mislabelled v1 manifest in a v2 list', async (t) => {
  let table = await create(t);
  table = await table.updatePartitionSpec(evolved);
  table = await table.append([row], { format: 'avro' });
  const spec = table.metadata['partition-specs'].at(-1);
  table = await useLegacyInlineSnapshot(table, spec);
  const inline = table.metadata.snapshots.at(-1).manifests[0];
  table = await table.deleteWhere(where);
  assert.equal(await table.countRows(), 0n);
  table = await table.rollback(table.metadata.snapshots[0]['snapshot-id']);

  table = await table.upgrade(2);
  table = await table.append([{ id: 3n, region: 'north' }], { format: 'avro' });
  const metadata = structuredClone(table.metadata);
  const snapshot = metadata.snapshots.at(-1);
  const snapshotId = snapshot['snapshot-id'];
  const path = new URL(snapshot['manifest-list']);
  const manifests = readManifestList(await readFile(path));
  const carried = manifests.find((manifest) => manifest.path === inline);
  assert.equal(carried.partitionSpecId, spec['spec-id']);
  carried.partitionSpecId = 0;
  await writeFile(path, encodeManifestList(
    2, snapshotId, snapshot['parent-snapshot-id'], snapshot['sequence-number'],
    manifests,
  ));
  // Simulate expiration of the original inline snapshot.
  metadata.snapshots = [snapshot];
  metadata['snapshot-log'] = metadata['snapshot-log'].slice(-1);
  await writeFile(
    new URL(table.metadataLocation), stringifyIcebergJson(metadata),
  );
  table = await LocalTable.open(table.directory);

  assert.equal(await table.countRows({ where }), 1n);
  assert.deepEqual(await Array.fromAsync(table.scan({ where })), [row]);
  table = await table.deleteWhere(where);
  assert.equal(await table.countRows(), 1n);
  assert.deepEqual(await Array.fromAsync(table.scan({ snapshotId, where })), [
    row,
  ]);
});

test('imports a v1 manifest with an evolved spec and no header ID', async (t) => {
  let table = await create(t);
  table = await table.updatePartitionSpec(evolved);
  const spec = table.metadata['partition-specs'].at(-1);
  const data = join(table.directory, 'incoming.avro');
  await writeFile(data, encodeRows(schema, [row]));
  const file = await table.describeDataFile(data);
  const bytes = encodeManifest(
    { version: 1, schema, spec, content: FileContent.Data },
    [{
      status: EntryStatus.Added,
      snapshotId: -1n,
      dataSequenceNumber: null,
      fileSequenceNumber: null,
      file,
    }],
  );
  const path = join(table.directory, 'incoming-manifest.avro');
  await writeFile(path, legacyManifest(bytes, spec));
  table = await table.appendManifests([path]);
  assert.deepEqual(await Array.fromAsync(table.scan({ where })), [row]);
  assert.equal((await table.planFiles())[0].specId, spec['spec-id']);
});

test('imports a v1 day partition stored as Avro int', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-legacy-manifest-day-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const definition = {
    type: 'struct', 'schema-id': 0,
    fields: [{ id: 1, name: 'date', type: 'date', required: true }],
  };
  const spec = {
    'spec-id': 0,
    fields: [{
      'source-id': 1, 'field-id': 1000, name: 'day', transform: 'day',
    }],
  };
  let table = await LocalTable.create(dir, definition, {
    formatVersion: 1, partitionSpec: spec,
  });
  table = await table.append([{ date: 2 }], { format: 'avro' });
  const data = join(dir, 'incoming.avro');
  await writeFile(data, encodeRows(definition, [{ date: 1 }]));
  const entry = {
    status: EntryStatus.Added,
    snapshotId: -1n,
    dataSequenceNumber: null,
    fileSequenceNumber: null,
    file: await table.describeDataFile(data),
  };
  const manifest = (type) => encodeManifestEntries(
    { version: 1, schema: definition, spec, content: FileContent.Data },
    [entry], new Map([['day', type]]),
  );
  const path = join(dir, 'legacy-day.avro');
  await writeFile(path, manifest('long'));
  await assert.rejects(
    table.appendManifests([path]), /different partition types/,
  );
  await writeFile(path, manifest('int'));
  table = await table.appendManifests([path]);
  const where = { op: 'eq', column: 'date', value: 1 };
  const [task] = await table.planFiles({ where });
  assert.deepEqual(task.file.partition, { day: 1 });
  assert.deepEqual(await Array.fromAsync(table.scan({ where })), [{ date: 1 }]);
  assert.equal(await table.countRows(), 2n);
});
