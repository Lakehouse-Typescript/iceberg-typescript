import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import {
  EntryStatus,
  FileContent,
  encodeManifest,
} from '../../dist/entrypoints/manifests.js';
import { IcebergTable, stringifyIcebergJson } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'message', type: 'string', required: false },
  ],
};
const row = (id, message = 'original') => ({ id: BigInt(id), message });
const head = (table) => table.metadata['current-snapshot-id'];
const ids = async (table, options) =>
  (
    await Array.fromAsync(table.scanAppends({ ...options, columns: ['id'] }))
  ).map((row) => row.id);

async function local(t, formatVersion, properties) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-append-range-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return LocalTable.create(dir, schema, { formatVersion, properties });
}

test('incremental appends report a v1 snapshot with no recorded operation',
  async (t) => {
    let table = await local(t, 1);
    table = await table.append([row(1)]);
    const first = head(table);
    table = await table.append([row(2)]);
    const metadata = structuredClone(table.metadata);
    delete metadata.snapshots[0].summary;
    await writeFile(
      new URL(table.metadataLocation), stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(table.directory);
    for (const version of [1, 2]) {
      assert.equal(table.metadata['format-version'], version);
      assert.equal(await table.countRows(), 2n);
      const invalid = {
        icebergCode: 'INVALID_OPERATION',
        message: new RegExp(`snapshot ${first}.*missing operation`),
      };
      await assert.rejects(table.planAppendFiles(), invalid);
      await assert.rejects(ids(table), invalid);
      assert.deepEqual(
        await ids(table, { fromSnapshotExclusive: first }), [2n],
      );
      if (version === 1) {
        table = await table.upgrade(2);
      }
    }
  },
);

test(
  'scans original v3 appends with the current schema, filters and lineage',
  async (t) => {
    let table = await local(t, 3);
    assert.deepEqual(await ids(table), []);
    await assert.rejects(
      table.planAppendFiles({ fromSnapshotExclusive: 1n }),
      /requires an end snapshot/,
    );
    table = await table.append([row(1), row(2)]);
    const first = head(table);
    table = await table.setRef('release', first, 'tag');
    table = await table.setRef('draft', first);
    table = await table.append([row(3, 'early')], { format: 'avro' });
    const second = head(table);
    table = await table.deleteWhere({ op: 'eq', column: 'id', value: 3n });
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 2n },
      { id: 200n },
    );
    table = await table.compact({ selection: { rewriteAll: true } });
    table = await table.append([row(99)], { branch: 'draft' });
    const draft = table.metadata.refs.draft['snapshot-id'];
    table = await table.updateSchema({
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], name: 'label' }],
    });
    table = await table.append([{ id: 4n, label: 'last' }]);
    const end = head(table);

    assert.deepEqual(await ids(table), [1n, 2n, 3n, 4n]);
    assert.deepEqual(await ids(table, { fromSnapshotExclusive: 'release' }), [
      3n,
      4n,
    ]);
    assert.deepEqual(
      await ids(table, {
        fromSnapshotInclusive: 'release',
        toSnapshot: second,
      }),
      [1n, 2n, 3n],
    );
    assert.deepEqual(
      await ids(table, { branch: 'draft', fromSnapshotExclusive: first }),
      [99n],
    );
    assert.deepEqual(await ids(table, { toSnapshot: draft }), [1n, 2n, 99n]);
    assert.deepEqual(
      await ids(table, {
        fromSnapshotInclusive: 'release',
        toSnapshot: 'release',
      }),
      [1n, 2n],
    );
    await assert.rejects(
      table.planAppendFiles({ fromSnapshotExclusive: draft, toSnapshot: end }),
      /not an ancestor/,
    );
    await assert.rejects(
      table.planAppendFiles({ branch: 'draft', toSnapshot: end }),
      /not on branch/,
    );
    await assert.rejects(
      table.planAppendFiles({ branch: 'release' }),
      /Unknown branch/,
    );
    await assert.rejects(
      table.planAppendFiles({ fromSnapshotInclusive: 'draft' }),
      /Unknown snapshot tag/,
    );
    assert.deepEqual(
      await table.planAppendFiles({
        fromSnapshotExclusive: end, toSnapshot: end,
      }),
      [],
    );
    assert.deepEqual(
      await Array.fromAsync(table.scanAppends({ fromSnapshotExclusive: end })),
      [],
    );
    const where = { op: 'eq', column: 'label', value: 'early' };
    const files = await table.planAppendFiles({ where });
    assert.equal(files.length, 1);
    assert.equal(files[0].snapshotId, second);
    assert.deepEqual(files[0].deletes, []);
    assert.deepEqual(
      await Array.fromAsync(
        table.scanAppends({
          where,
          columns: ['label'],
          lineage: true,
          fileConcurrency: 2,
          rowGroupConcurrency: 3,
        }),
      ),
      [{ label: 'early', _row_id: 2n, _last_updated_sequence_number: 2n }],
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ columns: ['id'] })))
        .map((row) => row.id)
        .sort(),
      [1n, 200n, 4n],
    );
  },
);

test(
  'uses an expired exclusive boundary and refuses to cross a missing ancestry link',
  async (t) => {
    let table = await local(t, 2);
    table = await table.append([row(1)], { format: 'avro' });
    const first = head(table);
    table = await table.setRef('old', first, 'tag');
    table = await table.append([row(2)]);
    const second = head(table);
    const cutoff = table.metadata.snapshots.at(-1)['timestamp-ms'] + 1;
    table = await table.append([row(3)]);
    table = await table.expireSnapshots({ olderThan: cutoff, retainLast: 1 });
    assert.ok(
      !table.metadata.snapshots.some(
        (snapshot) => snapshot['snapshot-id'] === second,
      ),
    );
    assert.deepEqual(await ids(table, { fromSnapshotExclusive: second }), [3n]);
    assert.deepEqual(await ids(table), [3n]);
    assert.deepEqual(await ids(table, { toSnapshot: 'old' }), [1n]);
    await assert.rejects(
      table.planAppendFiles({ fromSnapshotInclusive: second }),
      /Unknown inclusive start/,
    );
    await assert.rejects(
      table.planAppendFiles({ fromSnapshotInclusive: 'old' }),
      /not an ancestor/,
    );
  },
);

test(
  'reads reused inline v1 manifests once and assigns appends by entry snapshot ID',
  async (t) => {
    let table = await local(t, 1);
    table = await table.append([row(1)]);
    const first = head(table);
    table = await table.append([row(2)], { format: 'avro' });
    table = await table.append([row(3)]);
    const metadata = structuredClone(table.metadata);
    for (const snapshot of metadata.snapshots) {
      const manifests = await loadSnapshotManifests(localFileIO, snapshot);
      snapshot.manifests = manifests.map(
        (manifest) => manifest.path,
      );
      delete snapshot['manifest-list'];
    }
    const seen = new Set();
    const legacy = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
      {
        read(path) {
          assert.ok(!seen.has(path), 'read a reused inline manifest twice');
          seen.add(path);
          return localFileIO.read(path);
        },
      },
    );
    const files = await legacy.planAppendFiles({
      fromSnapshotExclusive: first,
    });
    assert.equal(seen.size, 3);
    assert.deepEqual(
      files.map((task) => task.snapshotId),
      metadata.snapshots.slice(1).map((snapshot) => snapshot['snapshot-id']),
    );
    seen.clear();
    assert.deepEqual(await ids(legacy, { fromSnapshotExclusive: first }), [
      2n,
      3n,
    ]);
  },
);

for (const formatVersion of [2, 3]) {
  test(`scans both appends when a v${formatVersion
    } manifest is registered again`, async (t) => {
    const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
    let table = await local(
      t,
      formatVersion,
      encryption ? { 'encryption.key-id': fixtureMasterKeyId } : undefined,
    );
    table = await table.append([row(10)], { encryption });
    const base = head(table);
    const data = pathToFileURL(join(table.directory, 'external.avro')).href;
    const bytes = encodeRows(schema, [row(42)]);
    await writeFile(new URL(data), bytes);
    const manifest = pathToFileURL(
      join(table.directory, 'external-manifest.avro'),
    ).href;
    const file = {
      content: FileContent.Data,
      path: data,
      format: 'AVRO',
      partition: {},
      recordCount: 1n,
      fileSize: BigInt(bytes.length),
    };
    await writeFile(
      new URL(manifest),
      encodeManifest(
        {
          version: formatVersion,
          schema,
          spec: { 'spec-id': 0, fields: [] },
          content: FileContent.Data,
        },
        [
          {
            status: EntryStatus.Added,
            snapshotId: null,
            dataSequenceNumber: null,
            fileSequenceNumber: null,
            file,
          },
        ],
      ),
    );
    table = await table.appendManifests([manifest], { encryption });
    const first = head(table);
    table = await table.removeFiles([data], { encryption });
    table = await table.appendManifests([manifest], { encryption });
    const second = head(table);
    table = await table.append([row(50)], { encryption });
    let reads = 0;
    const observed = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      read(path) {
        if (path === manifest) {
          reads++;
        }
        return localFileIO.read(path);
      },
    });
    const options = { fromSnapshotExclusive: base, encryption };
    const appends = await observed.planAppendFiles(options);
    assert.deepEqual(
      appends.map((task) => task.snapshotId),
      [first, second, head(table)],
    );
    assert.deepEqual(
      appends
        .slice(0, 2)
        .map((task) => [task.file.path, task.fileSequenceNumber]),
      [
        [data, 2n],
        [data, 4n],
      ],
    );
    assert.equal(reads, 2);
    reads = 0;
    const rows = await Array.fromAsync(
      observed.scanAppends({ ...options, lineage: formatVersion === 3 }),
    );
    assert.deepEqual(
      rows.map((row) => row.id),
      [42n, 42n, 50n],
    );
    if (formatVersion === 3) {
      assert.deepEqual(
        rows
          .slice(0, 2)
          .map((row) => [row._row_id, row._last_updated_sequence_number]),
        [
          [1n, 2n],
          [2n, 4n],
        ],
      );
    }
    assert.equal(reads, 2);
  });
}

test(
  'reads carried manifests once when incremental appends span both upgrades',
  async (t) => {
    let table = await local(t, 1);
    table = await table.append([row(1)]);
    const metadata = structuredClone(table.metadata);
    const [first] = metadata.snapshots;
    first.manifests = (await loadSnapshotManifests(localFileIO, first)).map(
      (manifest) => manifest.path,
    );
    delete first['manifest-list'];
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(table.directory);
    table = await table.upgrade(2);
    table = await table.append([row(2)]);
    table = await table.upgrade(3);
    table = await table.append([row(3)]);
    assert.ok(
      (await table.planFiles()).every((task) => task.file.firstRowId != null),
    );

    const reads = new Set();
    const observed = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(path) {
        assert.ok(!reads.has(path), `read a carried manifest twice: ${path}`);
        reads.add(path);
        return localFileIO.read(path);
      },
    });
    const tasks = await observed.planAppendFiles();
    assert.deepEqual(
      tasks.map((task) => task.snapshotId),
      table.metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
    );
    assert.deepEqual(
      tasks.map((task) => task.fileSequenceNumber),
      [0n, 1n, 2n],
    );
    assert.deepEqual(
      tasks.map((task) => task.file.firstRowId),
      [null, null, 0n],
    );
  },
);
