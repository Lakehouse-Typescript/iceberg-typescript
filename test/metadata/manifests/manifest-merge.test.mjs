import { temporaryDirectory } from '../../runtime/test-files.mjs';
import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../../dist/entrypoints/metadata.js';
import {
  manifestMergeBins,
} from '../../../dist/maintenance/manifests/merge.js';
import { EntryStatus, loadManifest } from '../../../dist/manifests/index.js';
import { loadSnapshotManifests } from
  '../../../dist/manifests/snapshot-manifests.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'label', type: 'string', required: false },
  ],
};
const row = (id, label = String(id)) => ({ id: BigInt(id), label });
const byId = (a, b) => Number(a.id - b.id);
const mergeProperties = {
  'commit.manifest-merge.enabled': 'true',
  'commit.manifest.min-count-to-merge': '2',
};
const manifests = (
  table,
  snapshot = selectSnapshot(table.metadata),
  encryption,
) => loadSnapshotManifests(localFileIO, snapshot, table.metadata, encryption);
const fileEntries = (table, manifest) =>
  loadManifest(
    localFileIO,
    manifest,
    table.metadata['partition-specs'].find(
      (spec) => spec['spec-id'] === manifest.partitionSpecId,
    ),
  ).then((result) => result.entries);

const directory = (t) => temporaryDirectory(t, 'iceberg-auto-manifests-');

test(
  'compaction packs deleted entries across manifests while honoring the manifest merge opt-out',
  async (t) => {
    const root = await directory(t);
    for (const enabled of [true, false]) {
      let table = await LocalTable.create(join(root, String(enabled)), schema, {
        formatVersion: 3,
        properties: {
          'commit.manifest-merge.enabled': String(enabled),
        },
      });
      for (let id = 1; id <= 6; id++) {
        table = await table.append([row(id)]);
      }
      const before = selectSnapshot(table.metadata);
      const prior = await manifests(table);
      assert.equal(prior.length, 6);
      const kept = prior.at(-1);
      const oldEntries = (
        await Promise.all(
          prior.slice(0, -1).map((manifest) => fileEntries(table, manifest)),
        )
      ).flat();
      const expectedRows = (
        await Array.fromAsync(table.scan({ lineage: true }))
      ).sort(byId);

      table = await table.compact({
        paths: oldEntries.map((entry) => entry.file.path),
      });
      const after = selectSnapshot(table.metadata);
      const output = await manifests(table, after);
      assert.equal(output.length, enabled ? 3 : 7);
      assert.equal(output.at(-1).path, kept.path);
      const deleted = (
        await Promise.all(
          output.slice(1, -1).map((manifest) => fileEntries(table, manifest)),
        )
      ).flat();
      assert.deepEqual(
        deleted,
        oldEntries.map((entry) => ({
          ...entry,
          status: EntryStatus.Deleted,
          snapshotId: after['snapshot-id'],
        })),
      );
      assert.deepEqual(
        (await Array.fromAsync(table.scan({ lineage: true }))).sort(byId),
        expectedRows,
      );
      assert.deepEqual(
        (
          await Array.fromAsync(
            table.scan({ snapshotId: before['snapshot-id'], lineage: true }),
          )
        ).sort(byId),
        expectedRows,
      );
    }
  },
);

test(
  'merges v3 append manifests in one snapshot and keeps old row IDs and files',
  async (t) => {
    const root = await directory(t);
    for (const [name, enabled, encryption] of [
      ['enabled', 'true'],
      ['disabled', 'false'],
      ['encrypted', 'true', fixtureEncryption],
    ]) {
      let table = await LocalTable.create(join(root, name), schema, {
        formatVersion: 3,
        properties: {
          ...mergeProperties,
          'commit.manifest-merge.enabled': enabled,
          ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
        },
      });
      const listSizes = [];
      const paths = new Set();
      for (let i = 1; i <= 3; i++) {
        table = await table.append([row(i)], { encryption });
        const list = await manifests(table, undefined, encryption);
        listSizes.push(list.length);
        list.forEach((item) => paths.add(item.path));
      }
      const enabledMerge = enabled === 'true';
      assert.deepEqual(listSizes, enabledMerge ? [1, 1, 1] : [1, 2, 3]);
      assert.equal(table.metadata['next-row-id'], enabledMerge ? 6n : 3n);
      const rows = await Array.fromAsync(
        table.scan({ encryption, lineage: true }),
      );
      const projection = ({
        id, _row_id: rowId,
        _last_updated_sequence_number: lastUpdatedSequenceNumber,
      }) => [
        id,
        rowId,
        lastUpdatedSequenceNumber,
      ];
      assert.deepEqual(rows.sort(byId).map(projection), [
        [1n, 0n, 1n],
        [2n, 1n, 2n],
        [3n, enabledMerge ? 3n : 2n, 3n],
      ]);
      const [first, second, third] = table.metadata.snapshots;
      assert.deepEqual(
        (
          await Array.fromAsync(
            table.scan({
              snapshotId: second['snapshot-id'],
              lineage: true,
              encryption,
            }),
          )
        )
          .sort(byId)
          .map(projection),
        [
          [1n, 0n, 1n],
          [2n, 1n, 2n],
        ],
      );
      assert.deepEqual(
        (
          await Array.fromAsync(
            table.scanAppends({
              fromSnapshotExclusive: first['snapshot-id'],
              encryption,
            }),
          )
        ).sort(byId),
        [row(2), row(3)],
      );
      if (enabledMerge) {
        const [merged] = await manifests(table, third, encryption);
        const entries = await fileEntries(table, merged);
        assert.deepEqual(
          entries.map(
            ({
              status,
              snapshotId,
              dataSequenceNumber,
              fileSequenceNumber,
              file,
            }) => [
              status,
              snapshotId,
              dataSequenceNumber,
              fileSequenceNumber,
              file.firstRowId,
            ],
          ),
          [
            [EntryStatus.Added, third['snapshot-id'], 3n, 3n, 3n],
            [EntryStatus.Existing, second['snapshot-id'], 2n, 2n, 1n],
            [EntryStatus.Existing, first['snapshot-id'], 1n, 1n, 0n],
          ],
        );
        assert.equal(merged.minSequenceNumber, 1n);
        assert.equal(third.summary['manifests-created'], '1');
        assert.equal(third.summary['manifests-replaced'], '1');
        if (encryption) {
          assert.ok(merged.keyMetadata?.length);
        }
      }
      const files = (await readdir(join(table.directory, 'metadata'))).filter(
        (name) => name.endsWith('-m0.avro'),
      );
      assert.equal(files.length, paths.size);
    }
  },
);

test(
  'merges delete manifests separately and drops tombstones from earlier snapshots',
  async (t) => {
    const dir = await directory(t);
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 2,
      properties: mergeProperties,
    });
    table = await table.append([row(1), row(2), row(3)]);
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 0n }]);
    table = await table.deleteEqual(['id'], [{ id: 2n }]);
    const deleteSnapshot = selectSnapshot(table.metadata);
    const [data, deletes] = await manifests(table);
    assert.equal(data.content, 0);
    assert.equal(deletes.content, 1);
    assert.deepEqual(
      (await fileEntries(table, deletes)).map((entry) => [
        entry.status,
        entry.file.content,
        entry.dataSequenceNumber,
      ]),
      [
        [EntryStatus.Added, 2, 3n],
        [EntryStatus.Existing, 1, 2n],
      ],
    );

    const reinserted = row(2, 'reinserted');
    table = await table.append([reinserted]);
    assert.deepEqual((await Array.fromAsync(table.scan())).sort(byId), [
      reinserted,
      row(3),
    ]);
    table = await table.removeFiles([file.path]);
    const removeSnapshot = selectSnapshot(table.metadata);
    const removal = (await manifests(table)).find(
      (manifest) => manifest.content === 0 && manifest.deletedFilesCount > 0,
    );
    assert.ok(removal);
    assert.ok(
      (await fileEntries(table, removal)).some(
        (entry) =>
          entry.status === EntryStatus.Deleted &&
          entry.snapshotId === removeSnapshot['snapshot-id'] &&
          entry.file.path === file.path,
      ),
    );
    table = await table.append([row(4)]);
    assert.ok(
      (await manifests(table))
        .filter((manifest) => manifest.content === 0)
        .every((manifest) => manifest.deletedFilesCount === 0),
    );
    table = await table.deleteEqual(['id'], [{ id: 9n }]);
    assert.ok(
      (await manifests(table)).every(
        (manifest) => manifest.deletedFilesCount === 0,
      ),
    );
    assert.deepEqual((await Array.fromAsync(table.scan())).sort(byId), [
      reinserted,
      row(4),
    ]);
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ snapshotId: removeSnapshot['snapshot-id'] }),
      ),
      [reinserted],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ snapshotId: deleteSnapshot['snapshot-id'] }),
      ),
      [row(3)],
    );
  },
);

test(
  'replans merges on an append retry and retains branch snapshots without leaking speculative manifests',
  async (t) => {
    const dir = await directory(t);
    const initial = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: mergeProperties,
    });
    const first = await initial.append([row(1)]);
    await first.append([row(2)]);
    const main = await first.append([row(3)]);
    assert.equal(main.metadata['next-row-id'], 6n);
    const fork = await main.setRef(
      'draft',
      first.metadata['current-snapshot-id'],
    );
    const table = await fork.append([row(4)], { branch: 'draft' });
    assert.equal(table.metadata['next-row-id'], 8n);
    const scan = async (ref) =>
      (await Array.fromAsync(table.scan({ ref, lineage: true })))
        .sort(byId)
        .map((record) => [
          record.id,
          record._row_id,
          record._last_updated_sequence_number,
        ]);
    assert.deepEqual(await scan('main'), [
      [1n, 0n, 1n],
      [2n, 1n, 2n],
      [3n, 3n, 3n],
    ]);
    assert.deepEqual(await scan('draft'), [
      [1n, 0n, 1n],
      [4n, 6n, 4n],
    ]);
    const visible = await Promise.all(
      table.metadata.snapshots.map((snapshot) => manifests(table, snapshot)),
    );
    assert.ok(visible.every((list) => list.length === 1));
    const files = (await readdir(join(table.directory, 'metadata'))).filter(
      (name) => name.endsWith('-m0.avro'),
    );
    assert.equal(files.length, 4);
  },
);

test(
  'packs manifests from the end by content and spec and keeps current deletions',
  () => {
    const manifest = (
      path,
      length,
      partitionSpecId = 0,
      content = 0,
      existingFilesCount = 1,
      snapshotId = 1n,
    ) => ({
      path,
      length: BigInt(length),
      partitionSpecId,
      content,
      snapshotId,
      existingFilesCount,
      addedFilesCount: 0,
    });
    const input = [
      manifest('new', 4, 2, 0, 0, 2n),
      manifest('middle', 4, 2),
      manifest('oldest', 4, 2),
      manifest('oversized', 99),
      manifest('old-delete', 1, 0, 0, 0),
      manifest('older', 2),
      manifest('oldest-2', 3),
      manifest('delete-new', 3, 2, 1, 1, 2n),
      manifest('delete-old', 4, 2, 1),
    ];
    const plan = [...manifestMergeBins(input, 2n, 10n)].map(
      ({ bin, first }) => [first.path, bin.map((item) => item.path)],
    );
    assert.deepEqual(plan, [
      ['new', ['new']],
      ['new', ['middle', 'oldest']],
      ['new', ['oversized']],
      ['new', ['older', 'oldest-2']],
      ['delete-new', ['delete-new', 'delete-old']],
    ]);
  },
);

test(
  'rolls new manifests by the configured size and leaves oversized entries intact',
  async (t) => {
    const dir = await directory(t);
    const initial = await LocalTable.create(dir, schema, {
      formatVersion: 1,
      properties: {
        ...mergeProperties,
        'commit.manifest.target-size-bytes': '1',
      },
    });
    const input = [row(1), row(2), row(3)];
    const table = await initial.append(input, { maxRowsPerFile: 1 });
    const files = await manifests(table);
    assert.equal(files.length, 3);
    assert.ok(
      files.every((file) => file.addedFilesCount === 1 && file.length > 1n),
    );
    assert.deepEqual((await Array.fromAsync(table.scan())).sort(byId), input);
  },
);

test(
  'accepts a signed 64-bit manifest target for appends and explicit rewrites',
  async (t) => {
    const root = await directory(t);
    for (const enabled of ['true', 'false']) {
      let table = await LocalTable.create(join(root, enabled), schema, {
        formatVersion: 3,
        properties: {
          ...mergeProperties,
          'commit.manifest-merge.enabled': enabled,
          'commit.manifest.target-size-bytes': '+9223372036854775807',
        },
      });
      table = await table.append([row(1)]);
      table = await table.append([row(2)]);
      assert.equal((await manifests(table)).length, enabled === 'true' ? 1 : 2);
      table = await table.rewriteManifests();
      const [manifest] = await manifests(table);
      assert.equal(manifest.existingFilesCount, 2);
      assert.deepEqual((await Array.fromAsync(table.scan())).sort(byId), [
        row(1),
        row(2),
      ]);
    }
  },
);

test(
  'assigns row IDs on the first merge after upgrading v1 and v2 snapshots to v3',
  async (t) => {
    const root = await directory(t);
    for (const formatVersion of [1, 2]) {
      let table = await LocalTable.create(
        join(root, String(formatVersion)),
        schema,
        { formatVersion, properties: mergeProperties },
      );
      table = await table.append([row(1)]);
      table = await table.append([row(2)]);
      const before = table.metadata['current-snapshot-id'];
      table = await (await table.upgrade(3)).append([row(3)]);
      const list = await manifests(table);
      assert.equal(list.length, 1);
      const [manifest] = list;
      assert.equal(manifest.existingFilesCount, 2);
      assert.equal(manifest.addedFilesCount, 1);
      assert.equal(table.metadata['next-row-id'], 3n);
      const historical = await Array.fromAsync(
        table.scan({ snapshotId: before, lineage: true }),
      );
      assert.deepEqual(
        historical.sort(byId).map((record) => [record.id, record._row_id]),
        [
          [1n, null],
          [2n, null],
        ],
      );
      const current = await Array.fromAsync(table.scan({ lineage: true }));
      const sequences = formatVersion === 1 ? [0n, 0n, 1n] : [1n, 2n, 3n];
      assert.deepEqual(
        current
          .sort(byId)
          .map((record) => [
            record.id,
            record._row_id,
            record._last_updated_sequence_number,
          ]),
        [
          [1n, 2n, sequences[0]],
          [2n, 1n, sequences[1]],
          [3n, 0n, sequences[2]],
        ],
      );
    }
  },
);
