import assert from 'node:assert/strict';
import { test } from 'node:test';
import { EntryStatus } from '../../dist/entrypoints/manifests.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { loadManifest } from '../../dist/manifests/index.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';
import { head, ids, latest, local, row, spec } from './cherry-pick-fixture.mjs';

for (const [formatVersion, inline, upgrade] of [
  [3, false],
  [4, false],
  [4, true],
  [4, false, true],
]) {
  test(
    'replays a v' +
      `${formatVersion}` +
      ' dynamic partition overwrite and rejects changed or missing ' +
      'files' +
      `${(() => {
        if (inline) {
          return ' with inline files';
        }
        if (upgrade) {
          return ' after upgrading a v3 parent';
        }
        return '';
      })()}`,
    async (t) => {
      const properties = inline
        ? { 'commit.v4.root-inline-max-files': '10' }
        : {};
      let table = await local(t, {
        formatVersion: upgrade ? 3 : formatVersion,
        partitionSpec: spec,
        properties,
      });
      table = await table.append([row(1, 'east'), row(2, 'west')]);
      if (upgrade) {
        table = await table.upgrade(4);
      }
      const base = head(table);
      const staged = await table.replacePartitions([row(3, 'east')], {
        stageOnly: true,
      });
      const source = latest(staged)['snapshot-id'];
      assert.equal(head(staged), base);
      assert.deepEqual(await ids(staged, { snapshotId: source }), [2n, 3n]);
      table = await staged.append([row(4, 'west')]);
      const east = (await table.planFiles()).find(
        (task) => task.file.partition.region === 'east',
      ).file.path;
      const missing = await table.removeFiles([east]);
      await assert.rejects(
        missing.cherryPick(source),
        /Missing required file to delete/,
      );

      const restored = await missing.rollback(head(table));
      const conflicted = await restored.append([row(5, 'east')]);
      await assert.rejects(conflicted.cherryPick(source), /changed partition/);
      const transient = (await conflicted.planFiles()).find(
        (task) =>
          task.file.partition.region === 'east' && task.file.path !== east,
      );
      const retired = await conflicted.removeFiles([transient.file.path]);
      await assert.rejects(retired.cherryPick(source), /changed partition/);

      const ready = await retired.rollback(head(table));
      const published = await ready.cherryPick(source);
      assert.deepEqual(await ids(published), [2n, 3n, 4n]);
      assert.equal(latest(published).summary['replace-partitions'], 'true');
      assert.equal(
        latest(published).summary['source-snapshot-id'],
        String(source),
      );
    },
  );
}

for (const formatVersion of [3, 4]) {
  test(
    'v' +
      `${formatVersion}` +
      ' replayed overwrites retire only deletion vectors for removed ' +
      'data files',
    async (t) => {
      let table = await local(t, { formatVersion, partitionSpec: spec });
      table = await table.append([
        row(1, 'east'),
        row(2, 'east'),
        row(3, 'west'),
        row(4, 'west'),
      ]);
      const [east, west] = (await table.planFiles())
        .map((task) => task.file)
        .sort((a, b) => a.partition.region.localeCompare(b.partition.region));
      table = await table.deletePositions(
        [east, west].map((file) => ({ path: file.path, position: 0n })),
      );
      const before = head(table);
      table = await table.replacePartitions([row(5, 'east')], {
        stageOnly: true,
      });
      const source = latest(table)['snapshot-id'];
      table = await table.append([row(6, 'west')]);
      table = await table.cherryPick(source);
      assert.deepEqual(await ids(table), [4n, 5n, 6n]);
      assert.deepEqual(await ids(table, { snapshotId: before }), [2n, 4n]);
      assert.equal(latest(table).summary['removed-delete-files'], '1');
      if (formatVersion === 4) {
        const vectors = (await table.planFiles()).flatMap((task) =>
          task.deletes.map(({ file }) => file.referencedDataFile),
        );
        assert.deepEqual(vectors, [west.path]);
        return;
      }
      const manifests = await loadSnapshotManifests(
        localFileIO,
        latest(table),
        table.metadata,
      );
      const vectors = [];
      for (const manifest of manifests.filter(
        (manifest) => manifest.content === 1,
      )) {
        const { entries } = await loadManifest(localFileIO, manifest, spec);
        vectors.push(
          ...entries.filter((entry) => entry.status !== EntryStatus.Deleted),
        );
      }
      assert.deepEqual(
        vectors.map(({ file }) => file.referencedDataFile),
        [west.path],
      );
    },
  );
}
