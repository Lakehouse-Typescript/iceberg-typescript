import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileTask } from '../scans/scan-task-fixture.mjs';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import { decodeAvro } from '../../dist/entrypoints/avro.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { encodeManifestList, readManifest }
  from '../../dist/entrypoints/manifests.js';
import {
  decodeInternalAvro, encodeAvro,
} from '../../dist/avro/container/index.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'part', type: 'string', required: false },
  ],
};
const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'part', transform: 'identity' },
  ],
};
const byPath = (left, right) => left.file.path.localeCompare(right.file.path);
const sortedTasks = async (table) =>
  (await table.planFiles())
    .map(fileTask)
    .sort(byPath);
const byId = (left, right) => Number(left.id - right.id);
const row = (id, part = 'a') => ({ id: BigInt(id), part });
const manifests = (table, ref = 'main') =>
  loadSnapshotManifests(
    localFileIO,
    selectSnapshot(table.metadata, { ref }),
    table.metadata,
  );

async function create(t, options) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-manifest-rewrite-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return LocalTable.create(path, schema, options);
}

async function legacyV2Manifest(t, {
  missingOrigin = false, retainedOrigin = false,
} = {}) {
  const empty = await create(t, {
    formatVersion: 2,
    properties: {
      'commit.manifest.min-count-to-merge': retainedOrigin ? '100' : '2',
    },
  });
  const base = await empty.append([row(1), row(2)], { maxRowsPerFile: 1 });
  const table = retainedOrigin ? await base.append([row(0)]) : base;
  const snapshot = selectSnapshot(table.metadata);
  const snapshotId = snapshot['snapshot-id'];
  const original = (await manifests(table)).find(({ snapshotId: id }) =>
    id === snapshotId,
  );
  const originId = base.metadata['current-snapshot-id'];
  const [source] = retainedOrigin ? await manifests(base) : [original];
  const { schema: physical, records, metadata } = decodeInternalAvro(
    await localFileIO.read(source.path),
  );
  const headers = Object.fromEntries(Object.entries(metadata)
    .filter(([key]) => !key.startsWith('avro.'))
    .map(([key, value]) => [key, value.toString('utf8')]));
  const entries = [...records].map((entry, index) => ({
    ...entry,
    status: 0,
    snapshot_id: missingOrigin && index === 1 ? snapshotId ^ 1n : originId,
    sequence_number: 0n,
    file_sequence_number: null,
  }));
  assert.equal(entries.length, 2);
  const bytes = encodeAvro(physical, entries, headers);
  await writeFile(new URL(original.path), bytes);
  await writeFile(new URL(snapshot['manifest-list']), encodeManifestList(
    2, snapshotId, undefined, snapshot['sequence-number'], [{
      ...original, length: BigInt(bytes.length), minSequenceNumber: 0n,
      addedFilesCount: 0, existingFilesCount: 2,
      addedRowsCount: 0n, existingRowsCount: 2n,
    }],
  ));
  if (retainedOrigin) {
    await writeFile(new URL(table.metadataLocation), stringifyIcebergJson({
      ...table.metadata,
      snapshots: [snapshot],
      'snapshot-log': table.metadata['snapshot-log'].filter((entry) =>
        entry['snapshot-id'] === snapshotId,
      ),
    }));
  }
  const opened = await LocalTable.open(table.directory);
  return { opened, original };
}

test('recovers known legacy v2 file sequences when rewriting manifests',
  async (t) => {
    const { opened } = await legacyV2Manifest(t);
    const rewritten = await opened.rewriteManifests();
    const after = await rewritten.planFiles();
    assert.deepEqual(after.map((task) => task.dataSequenceNumber), [0n, 0n]);
    assert.deepEqual(after.map((task) => task.fileSequenceNumber), [1n, 1n]);
    assert.deepEqual((await Array.fromAsync(rewritten.scan())).sort(byId), [
      row(1), row(2),
    ]);
  },
);

test('recovers an expired v2 addition snapshot from retained metadata',
  async (t) => {
    const { opened } = await legacyV2Manifest(t, { retainedOrigin: true });
    const before = await opened.planFiles();
    assert.deepEqual(before.map((task) => task.fileSequenceNumber), [
      null, null,
    ]);
    const rewritten = await opened.rewriteManifests();
    const after = await rewritten.planFiles();
    assert.deepEqual(after.map((task) => task.fileSequenceNumber), [1n, 1n]);

    const { opened: removalTable } = await legacyV2Manifest(t, {
      retainedOrigin: true,
    });
    const [target] = await removalTable.planFiles();
    const remaining = await removalTable.removeFiles([target.file.path]);
    assert.equal((await remaining.planFiles())[0].fileSequenceNumber, 1n);
  },
);

test('retains unresolved v2 manifests during automatic merges', async (t) => {
  const { opened, original } = await legacyV2Manifest(t, {
    missingOrigin: true,
  });
  const before = await opened.planFiles();
  assert.deepEqual(before.map((task) => task.fileSequenceNumber), [null, null]);
  await assert.rejects(
    opened.rewriteManifests(), /Could not recover.*addition snapshot/,
  );
  await assert.rejects(
    opened.removeFiles([before[1].file.path]), /requires data and file/,
  );

  const appended = await opened.append([row(3)]);
  const merged = await appended.append([row(4)]);
  const current = await manifests(merged);
  assert.equal(current.length, 2);
  assert.ok(current.some(({ path }) => path === original.path));
  assert.deepEqual((await Array.fromAsync(merged.scan())).sort(byId), [
    row(1), row(2), row(3), row(4),
  ]);
});

test(
  'consolidates v3 manifests across spec evolution while retaining deletes and row lineage',
  async (t) => {
    let table = await create(t, {
      formatVersion: 3,
      partitionSpec,
      properties: {
        'write.delete.mode': 'merge-on-read',
        'commit.manifest-merge.enabled': 'false',
      },
    });
    table = await table.append([row(1), row(2, 'b'), row(8, 'b')], {
      format: 'avro',
    });
    table = await table.append([row(3, 'b')]);
    table = await table.append([row(4)]);
    const discarded = (
      await table.planFiles({ where: { op: 'eq', column: 'id', value: 4n } })
    )[0].file.path;
    table = await table.removeFiles([discarded]);
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 2n });
    table = await table.updatePartitionSpec([
      {
        'source-id': 1,
        'field-id': 1001,
        name: 'by_id',
        transform: 'identity',
      },
    ]);
    table = await table.append([row(5), row(6, 'b')]);
    table = await table.append([row(7)]);

    const parent = selectSnapshot(table.metadata);
    const old = await manifests(table);
    assert.ok(
      old.some(
        (manifest) => manifest.content === 0 && manifest.deletedFilesCount > 0,
      ),
    );
    const deletes = old.filter((manifest) => manifest.content === 1);
    assert.equal(deletes.length, 1);
    const before = await sortedTasks(table);
    const rows = (await Array.fromAsync(table.scan({ lineage: true }))).sort(
      byId,
    );
    const dataPaths = await readdir(join(table.directory, 'data'));

    const rewritten = await table.rewriteManifests();
    const snapshot = selectSnapshot(rewritten.metadata);
    assert.equal(snapshot['parent-snapshot-id'], parent['snapshot-id']);
    const totals = Object.fromEntries(
      Object.entries(parent.summary).filter(([key]) =>
        key.startsWith('total-'),
      ),
    );
    assert.equal(totals['total-records'], '7');
    assert.deepEqual(snapshot.summary, {
      ...totals,
      operation: 'replace',
      'manifests-replaced': '5',
      'manifests-kept': '1',
      'entries-processed': '6',
      'manifests-created': '2',
    });
    const after = await manifests(rewritten);
    assert.deepEqual(
      after.filter((manifest) => manifest.content === 1),
      deletes,
    );
    for (const manifest of after.filter((manifest) => manifest.content === 0)) {
      assert.equal(manifest.addedFilesCount, 0);
      assert.equal(manifest.deletedFilesCount, 0);
      const spec = rewritten.metadata['partition-specs'].find(
        (spec) => spec['spec-id'] === manifest.partitionSpecId,
      );
      const entries = Array.from(
        readManifest(await localFileIO.read(manifest.path), manifest, spec),
      );
      assert.ok(
        entries.every(
          (entry) => entry.status === 0 && entry.file.firstRowId !== null,
        ),
      );
    }
    assert.deepEqual(await sortedTasks(rewritten), before);
    assert.deepEqual(
      (await Array.fromAsync(rewritten.scan({ lineage: true }))).sort(byId),
      rows,
    );
    assert.deepEqual(await readdir(join(table.directory, 'data')), dataPaths);
    assert.deepEqual(
      await Array.fromAsync(
        rewritten.scanAppends({ fromSnapshotExclusive: parent['snapshot-id'] }),
      ),
      [],
    );
  },
);

test(
  'selects and clusters manifests on a branch, honoring the size target',
  async (t) => {
    let table = await create(t, { formatVersion: 2, partitionSpec });
    assert.equal(await table.rewriteManifests(), table);
    await assert.rejects(
      table.rewriteManifests({ targetSizeBytes: 0 }),
      /Invalid manifest target size/,
    );
    table = await table.append([row(1), row(2, 'b')]);
    const original = (await manifests(table))[0];
    table = await table.setRef('draft', table.metadata['current-snapshot-id']);
    table = await table.append([row(3), row(4, 'b')], { branch: 'draft' });
    table = await table.append([row(5), row(6, 'b')], { branch: 'draft' });
    assert.equal(
      await table.rewriteManifests({ branch: 'draft', rewriteIf: () => false }),
      table,
    );
    const clustered = await table.rewriteManifests({
      branch: 'draft',
      rewriteIf: (manifest) => manifest.path !== original.path,
      clusterBy: (file) => file.partition.part,
    });
    assert.deepEqual(await manifests(clustered), [original]);
    const draft = await manifests(clustered, 'draft');
    assert.deepEqual(
      draft.map((manifest) => manifest.existingFilesCount),
      [2, 2, 0],
    );
    assert.deepEqual(draft[2], original);
    const limited = await clustered.rewriteManifests({
      branch: 'draft',
      targetSizeBytes: 1,
    });
    assert.ok(
      (await manifests(limited, 'draft')).every(
        (manifest) => manifest.existingFilesCount === 1,
      ),
    );
    assert.deepEqual(
      (await Array.fromAsync(limited.scan({ ref: 'draft' }))).sort(byId),
      [row(1), row(2, 'b'), row(3), row(4, 'b'), row(5), row(6, 'b')],
    );
    assert.deepEqual((await Array.fromAsync(limited.scan())).sort(byId), [
      row(1),
      row(2, 'b'),
    ]);
  },
);

test('skips clean manifests within the target only when requested', async (t) => {
  for (const formatVersion of [1, 2, 3, 4]) {
    let table = await create(t, { formatVersion });
    await assert.rejects(
      table.rewriteManifests({ skipIfOptimal: 'yes' }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    table = await table.append([row(1), row(2)], { format: 'avro' });
    const original = await manifests(table);
    assert.equal(original.length, 1);
    assert.equal(await table.rewriteManifests({ skipIfOptimal: true }), table);
    assert.deepEqual(await manifests(table), original);

    const rewritten = await table.rewriteManifests();
    assert.notEqual(rewritten.metadata['current-snapshot-id'],
      table.metadata['current-snapshot-id']);
    assert.deepEqual((await Array.fromAsync(rewritten.scan())).sort(byId), [
      row(1), row(2),
    ]);
  }
});

test('rewrites selected groups when merging or splitting is needed', async (t) => {
  let table = await create(t, {
    formatVersion: 2,
    partitionSpec,
    properties: { 'commit.manifest-merge.enabled': 'false' },
  });
  table = await table.append([row(1), row(2, 'b')], { format: 'avro' });
  const original = (await manifests(table))[0];
  table = await table.setRef('draft', table.metadata['current-snapshot-id']);
  table = await table.append([row(3)], { branch: 'draft', format: 'avro' });
  let selected = 0;
  assert.equal(await table.rewriteManifests({
    branch: 'draft', skipIfOptimal: true,
    rewriteIf: (manifest) => {
      selected++;
      return manifest.path === original.path;
    },
  }), table);
  assert.equal(selected, 2);

  const merged = await table.rewriteManifests({
    branch: 'draft', skipIfOptimal: true,
  });
  assert.equal((await manifests(merged, 'draft')).length, 1);
  assert.deepEqual(await manifests(merged), [original]);
  const split = await merged.rewriteManifests({
    branch: 'draft', skipIfOptimal: true, targetSizeBytes: 1,
  });
  assert.equal((await manifests(split, 'draft')).length, 3);
  const rows = (await Array.fromAsync(split.scan({ ref: 'draft' }))).sort(byId);
  assert.deepEqual(rows, [
    row(1), row(2, 'b'), row(3),
  ]);
});

test('retains clean manifests that cannot be combined within the target',
  async (t) => {
    for (const formatVersion of [2, 4]) {
      let table = await create(t, {
        formatVersion,
        properties: { 'commit.manifest-merge.enabled': 'false' },
      });
      table = await table.append([row(1)], { format: 'avro' });
      table = await table.append([row(2)], { format: 'avro' });
      const original = await manifests(table);
      assert.equal(original.length, 2);
      const targetSizeBytes = Number(original.reduce((max, manifest) =>
        manifest.length > max ? manifest.length : max, 0n,
      ));
      assert.equal(await table.rewriteManifests({
        skipIfOptimal: true, targetSizeBytes,
      }), table);
    }
  });

test('merges a size bin while retaining another manifest', async (t) => {
  for (const formatVersion of [2, 4]) {
    let table = await create(t, {
      formatVersion,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    table = await table.append([row(1)], { format: 'avro' });
    table = await table.append([row(2)], { format: 'avro' });
    table = await table.append(
      Array.from({ length: 12 }, (_, i) => row(i + 3)),
      { format: 'avro', maxRowsPerFile: 1 },
    );
    const original = await manifests(table);
    const [large] = original.filter((manifest) => manifest.addedFilesCount > 1);
    const small = original.filter((manifest) => manifest !== large);
    assert.ok(large);
    assert.equal(small.length, 2);
    const targetSizeBytes = Number(small[0].length + small[1].length);
    assert.ok(large.length <= BigInt(targetSizeBytes));
    assert.ok(small.every((manifest) =>
      large.length + manifest.length > BigInt(targetSizeBytes)
    ));

    const rewritten = await table.rewriteManifests({
      skipIfOptimal: true, targetSizeBytes,
    });
    const after = await manifests(rewritten);
    assert.ok(after.some(({ path }) => path === large.path));
    assert.ok(small.every(({ path }) => !after.some((m) => m.path === path)));
    assert.deepEqual((await Array.fromAsync(rewritten.scan())).sort(byId),
      (await Array.fromAsync(table.scan())).sort(byId));
  }
});

test('retains an optimal spec while rewriting another spec', async (t) => {
  for (const formatVersion of [2, 4]) {
    let table = await create(t, {
      formatVersion,
      partitionSpec,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    table = await table.append([row(1)], { format: 'avro' });
    table = await table.append([row(2)], { format: 'avro' });
    table = await table.updatePartitionSpec([
      {
        'source-id': 1, 'field-id': 1001, name: 'by_id', transform: 'identity',
      },
    ]);
    table = await table.append([row(3)], { format: 'avro' });
    const original = await manifests(table);
    const [optimal] = original.filter(({ partitionSpecId }) =>
      partitionSpecId === 1
    );
    assert.ok(optimal);
    const rewritten = await table.rewriteManifests({ skipIfOptimal: true });
    const after = await manifests(rewritten);
    assert.equal(after.length, 2);
    assert.ok(after.some(({ path }) => path === optimal.path));
    assert.ok(after.some(({ partitionSpecId }) => partitionSpecId === 0));
    assert.deepEqual((await Array.fromAsync(rewritten.scan())).sort(byId), [
      row(1), row(2), row(3),
    ]);
  }
});

test('honors explicit clustering and snapshot metadata with optimization enabled',
  async (t) => {
    let table = await create(t, { formatVersion: 2, partitionSpec });
    table = await table.append([row(1), row(2, 'b')], { format: 'avro' });
    const annotated = await table.rewriteManifests({
      skipIfOptimal: true,
      snapshotSummary: { reason: 'maintenance' },
    });
    assert.equal(
      selectSnapshot(annotated.metadata).summary.reason, 'maintenance',
    );
    const clustered = await annotated.rewriteManifests({
      skipIfOptimal: true,
      clusterBy: (file) => file.partition.part,
    });
    assert.equal((await manifests(clustered)).length, 2);
  });

test('removes deleted entries even when a manifest is within the target',
  async (t) => {
    let table = await create(t, { formatVersion: 2 });
    table = await table.append([row(1), row(2)], {
      format: 'avro', maxRowsPerFile: 1,
    });
    const [file] = await table.planFiles();
    table = await table.removeFiles([file.file.path]);
    assert.ok((await manifests(table)).some((manifest) =>
      manifest.deletedFilesCount > 0
    ));
    const rewritten = await table.rewriteManifests({ skipIfOptimal: true });
    assert.notEqual(rewritten.metadata['current-snapshot-id'],
      table.metadata['current-snapshot-id']);
    assert.ok((await manifests(rewritten)).every((manifest) =>
      manifest.deletedFilesCount === 0
    ));
    assert.deepEqual((await Array.fromAsync(rewritten.scan())).sort(byId),
      (await Array.fromAsync(table.scan())).sort(byId));
  });

test('rewrites masked and inline v4 manifests with optimization enabled',
  async (t) => {
    let table = await create(t, { formatVersion: 4 });
    table = await table.append([row(1), row(2), row(3)], {
      format: 'avro', maxRowsPerFile: 1,
    });
    const [file] = await table.planFiles();
    table = await table.removeFiles([file.file.path]);
    assert.ok((await manifests(table)).some((manifest) =>
      manifest.hasPositionChanges
    ));
    const rewritten = await table.rewriteManifests({ skipIfOptimal: true });
    assert.notEqual(rewritten.metadata['current-snapshot-id'],
      table.metadata['current-snapshot-id']);
    assert.deepEqual((await Array.fromAsync(rewritten.scan())).sort(byId),
      (await Array.fromAsync(table.scan())).sort(byId));

    let inline = await create(t, {
      formatVersion: 4,
      properties: { 'commit.v4.root-inline-max-files': '4' },
    });
    inline = await inline.append([row(4)], { format: 'avro' });
    const external = await inline.rewriteManifests({ skipIfOptimal: true });
    assert.notEqual(external.metadata['current-snapshot-id'],
      inline.metadata['current-snapshot-id']);
    assert.deepEqual(await Array.fromAsync(external.scan()), [row(4)]);
  });

test(
  'rewrites retained manifests after their partition source schema expires',
  async (t) => {
    for (const formatVersion of [1, 2, 3]) {
      let table = await create(t, {
        formatVersion,
        partitionSpec,
        properties: { 'commit.manifest-merge.enabled': 'false' },
      });
      table = await table.append([row(1, 'historical'), row(2, 'historical')], {
        format: 'avro',
        maxRowsPerFile: 1,
      });
      const [old] = await table.planFiles({
        where: { op: 'eq', column: 'id', value: 1n },
      });
      const [original] = await manifests(table);
      const originalHeader = decodeAvro(
        await localFileIO.read(original.path),
      ).metadata;
      table = await table.updatePartitionSpec(
        formatVersion === 1
          ? [{ ...partitionSpec.fields[0], transform: 'void' }]
          : [],
      );
      table = await table.updateSchema({
        ...schema,
        fields: [schema.fields[0]],
      });
      table = await table.append([{ id: 3n }], { format: 'avro' });
      table = await table.expireSnapshots({ olderThan: Date.now() + 1000 });

      // An external catalog may discard schemas that no surviving snapshot
      // names.
      const metadata = structuredClone(table.metadata);
      const current = metadata['current-schema-id'];
      assert.equal(metadata.snapshots.length, 1);
      metadata.schemas = metadata.schemas.filter(
        (schema) => schema['schema-id'] === current,
      );
      await writeFile(
        new URL(table.metadataLocation),
        stringifyIcebergJson(metadata),
      );
      table = await LocalTable.open(table.directory);
      const before = await sortedTasks(table);

      table = await table.rewriteManifests();
      assert.deepEqual(await sortedTasks(table), before);
      const [manifest] = (await manifests(table)).filter(
        (manifest) => manifest.partitionSpecId === partitionSpec['spec-id'],
      );
      const bytes = await localFileIO.read(manifest.path);
      const header = decodeAvro(bytes).metadata;
      assert.deepEqual(header.schema, originalHeader.schema);
      assert.deepEqual(header['schema-id'], originalHeader['schema-id']);
      const [entry] = Array.from(readManifest(bytes, manifest, partitionSpec));
      assert.deepEqual(entry.file.partition, { part: 'historical' });
      assert.equal(entry.status, 0);
      assert.equal(entry.dataSequenceNumber, old.dataSequenceNumber);
      assert.equal(entry.fileSequenceNumber, old.fileSequenceNumber);
      assert.deepEqual((await Array.fromAsync(table.scan())).sort(byId), [
        { id: 1n },
        { id: 2n },
        { id: 3n },
      ]);

      table = await table.removeFiles([old.file.path]);
      assert.deepEqual((await Array.fromAsync(table.scan())).sort(byId), [
        { id: 2n },
        { id: 3n },
      ]);
      table = await table.replacePartitions([{ id: 4n }], { format: 'avro' });
      assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 4n }]);
    }
  },
);

test(
  'cleans a failed attempt and replans from the current snapshot on retry',
  async (t) => {
    let table = await create(t, { formatVersion: 1 });
    table = await table.append([row(1)]);
    const current = await table.append([row(2)]);
    const root = join(table.directory, 'metadata');
    const filesBefore = await readdir(root);
    await assert.rejects(
      table.rewriteManifests({ retries: 0 }),
      CommitConflictError,
    );
    assert.deepEqual(await readdir(root), filesBefore);
    const rewritten = await table.rewriteManifests({ retries: 1 });
    assert.equal(
      selectSnapshot(rewritten.metadata)['parent-snapshot-id'],
      current.metadata['current-snapshot-id'],
    );
    assert.equal(
      selectSnapshot(rewritten.metadata).summary['manifests-replaced'],
      '2',
    );
    assert.deepEqual((await Array.fromAsync(rewritten.scan())).sort(byId), [
      row(1),
      row(2),
    ]);
  },
);

test(
  'rewrites data and delete manifests separately, preserving Puffin offsets and sequence numbers',
  async (t) => {
    let table = await create(t, {
      formatVersion: 3,
      partitionSpec,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    table = await table.append([row(1), row(2), row(3), row(4)], {
      maxRowsPerFile: 2,
    });
    const planned = await table.planFiles();
    table = await table.deletePositions(
      planned.map(({ file }) => ({ path: file.path, position: 0n })),
    );
    table = await table.deleteEqual(['id'], [row(2)], {
      partitionSpec: 'current',
    });
    const before = await manifests(table);
    const tasks = await sortedTasks(table);
    const rows = (await Array.fromAsync(table.scan({ lineage: true }))).sort(
      byId,
    );
    const rewritten = await table.rewriteManifests({ content: 'deletes' });
    const after = await manifests(rewritten);
    assert.deepEqual(
      after.filter((item) => item.content === 0),
      before.filter((item) => item.content === 0),
    );
    assert.equal(after.filter((item) => item.content === 1).length, 1);
    assert.equal(
      after.find((item) => item.content === 1).existingFilesCount, 3,
    );
    assert.deepEqual(await sortedTasks(rewritten), tasks);
    assert.deepEqual(
      (await Array.fromAsync(rewritten.scan({ lineage: true }))).sort(byId),
      rows,
    );
    const all = await rewritten.rewriteManifests({ content: 'all' });
    assert.deepEqual(
      (await manifests(all)).map((item) => item.content).sort(),
      [0, 1],
    );
    assert.deepEqual(
      (await Array.fromAsync(all.scan({ lineage: true }))).sort(byId),
      rows,
    );
  },
);
