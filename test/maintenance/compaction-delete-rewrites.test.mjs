import assert from 'node:assert/strict';
import { readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { readPositionDeletes, readVector } from '../../dist/scan/index.js';
import { compare, createTable, row, schema } from './compact-fixture.mjs';

test(
  'rewrites v2 position deletes, dropping dangling rows and preserving their data sequence',
  async (t) => {
    let table = await createTable(t, 2);
    table = await table.append([row(1), row(2)]);
    const [old] = await table.planFiles();
    table = await table.append([row(3), row(4), row(5)]);
    const live = (await table.planFiles()).find(
      (task) => task.file.path !== old.file.path,
    );
    table = await table.deletePositions([
      { path: old.file.path, position: 0n },
      { path: live.file.path, position: 0n },
    ]);
    table = await table.deletePositions([
      { path: live.file.path, position: 1n },
    ]);
    table = await table.removeFiles([old.file.path]);
    table = await table.append([row(7)]);
    const snapshot = table.metadata['current-snapshot-id'];
    const before = (await table.planFiles())
      .map((task) => task.file.path)
      .sort();
    const inputs = (await table.planFiles()).find(
      (task) => task.file.path === live.file.path,
    ).deletes;
    assert.equal(inputs.length, 2);
    assert.ok(
      (
        await readPositionDeletes(
          localFileIO,
          inputs.find((task) => task.file.recordCount === 2n).file,
        )
      ).has(old.file.path),
    );
    const dataSequence = inputs.reduce(
      (max, input) =>
        input.dataSequenceNumber > max ? input.dataSequenceNumber : max,
      0n,
    );
    assert.equal(await table.rewritePositionDeleteFiles(), table);
    table = await table.rewritePositionDeleteFiles({
      selection: { minInputFiles: 2 },
      expectedSnapshotId: snapshot,
    });
    const tasks = await table.planFiles();
    assert.deepEqual(tasks.map((task) => task.file.path).sort(), before);
    const [replacement] = tasks.find(
      (task) => task.file.path === live.file.path,
    ).deletes;
    assert.equal(
      tasks.find((task) => task.file.path === live.file.path).deletes.length,
      1,
    );
    assert.equal(replacement.file.format, 'PARQUET');
    assert.equal(replacement.dataSequenceNumber, dataSequence);
    assert.ok(replacement.fileSequenceNumber > replacement.dataSequenceNumber);
    assert.deepEqual(
      await readPositionDeletes(localFileIO, replacement.file),
      new Map([[live.file.path, new Set([0n, 1n])]]),
    );
    const expected = [row(5), row(7)];
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).sort(compare),
      expected,
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ snapshotId: snapshot }))).sort(
        compare,
      ),
      expected,
    );
    await assert.rejects(
      table.rewritePositionDeleteFiles({ expectedSnapshotId: snapshot }),
      CommitConflictError,
    );
  },
);

test(
  'caps v2 position-delete rewrites and retains the other live delete files',
  async (t) => {
    let table = await createTable(t, 2);
    table = await table.append([1, 2, 3, 4, 5].map((id) => row(id)));
    const [data] = await table.planFiles();
    for (const position of [0n, 1n, 2n]) {
      table = await table.deletePositions([{ path: data.file.path, position }]);
    }
    const snapshotId = table.metadata['current-snapshot-id'];
    const [before] = await table.planFiles();
    const paths = before.deletes.map(({ file }) => file.path);
    const compacted = await table.rewritePositionDeleteFiles({
      expectedSnapshotId: snapshotId,
      selection: {
        minInputFiles: 3,
        maxFilesToRewrite: 2,
        rewriteJobOrder: 'bytes-desc',
      },
    });
    const [after] = await compacted.planFiles();
    assert.equal(after.file.path, data.file.path);
    assert.equal(after.deletes.length, 2);
    assert.equal(
      after.deletes.filter(({ file }) => paths.includes(file.path)).length,
      1,
    );
    const replacement = after.deletes.find(
      ({ file }) => !paths.includes(file.path),
    );
    assert.equal(replacement.file.recordCount, 2n);
    assert.deepEqual((await Array.fromAsync(compacted.scan())).sort(compare), [
      row(4),
      row(5),
    ]);
    assert.deepEqual(
      (await Array.fromAsync(compacted.scan({ snapshotId }))).sort(compare),
      [row(4), row(5)],
    );
  },
);

test(
  'migrates selected v2 deletes to v3 vectors and merges all positions for each affected data file',
  async (t) => {
    let table = await createTable(t, 2);
    await assert.rejects(
      (await createTable(t, 1)).rewritePositionDeleteFiles(),
      /requires Iceberg v2 or later/,
    );
    table = await table.append([1, 2, 3].map((id) => row(id)));
    const [first] = await table.planFiles();
    table = await table.append([4, 5, 6].map((id) => row(id)));
    const second = (await table.planFiles()).find(
      (task) => task.file.path !== first.file.path,
    );
    table = await table.deletePositions([
      { path: first.file.path, position: 0n },
    ]);
    const [single] = (await table.planFiles()).find(
      (task) => task.file.path === first.file.path,
    ).deletes;
    table = await table.deletePositions([
      { path: first.file.path, position: 1n },
      { path: second.file.path, position: 0n },
    ]);
    const [shared] = (await table.planFiles()).find(
      (task) => task.file.path === second.file.path,
    ).deletes;
    table = await table.deleteEqual(['id'], [row(5)], {
      partitionSpec: 'current',
    });
    const before = table.metadata['current-snapshot-id'];
    table = await table.upgrade(3);

    const dataDir = join(table.directory, 'data');
    const files = (await readdir(dataDir, { recursive: true })).sort();
    const failure = new Error('cancel migration');
    await assert.rejects(
      table.rewritePositionDeleteFiles({
        onProgress(progress) {
          if (progress.phase === 'commit') {
            throw failure;
          }
        },
      }),
      failure,
    );
    assert.deepEqual(
      (await readdir(dataDir, { recursive: true })).sort(),
      files,
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );

    const partial = await table.rewritePositionDeleteFiles({
      paths: [single.file.path],
      expectedSnapshotId: before,
    });
    const partialTasks = await partial.planFiles();
    const vector = partialTasks
      .find((task) => task.file.path === first.file.path)
      .deletes.find((task) => task.file.format === 'PUFFIN');
    assert.deepEqual(
      [...(await readVector(localFileIO, vector.file)).positions()],
      [0n, 1n],
    );
    assert.equal(vector.dataSequenceNumber, shared.dataSequenceNumber);
    assert.ok(vector.fileSequenceNumber > vector.dataSequenceNumber);
    assert.ok(
      partialTasks
        .find((task) => task.file.path === second.file.path)
        .deletes.some((task) => task.file.path === shared.file.path),
    );
    const visible = await Array.fromAsync(partial.scan({ lineage: true }));
    const migrated = await partial.rewritePositionDeleteFiles({
      selection: { maxFilesToRewrite: 1 },
    });
    const after = await migrated.planFiles();
    const deleteFiles = await Array.fromAsync(
      migrated.scanMetadata('delete_files'),
    );
    assert.deepEqual(
      deleteFiles.map((file) => [file.content, file.file_format]).sort(),
      [
        [1, 'PUFFIN'],
        [1, 'PUFFIN'],
        [2, 'PARQUET'],
      ],
    );
    assert.deepEqual(
      after.map(({ file }) => file.path).sort(),
      [first.file.path, second.file.path].sort(),
    );
    assert.deepEqual(
      new Set(
        after.flatMap((task) => task.deletes.map((item) => item.file.format)),
      ),
      new Set(['PUFFIN', 'PARQUET']),
    );
    assert.ok(
      after.every(
        (task) =>
          !task.deletes.some(
            (item) =>
              item.file.path === shared.file.path ||
              item.file.path === single.file.path,
          ),
      ),
    );
    assert.ok(
      after
        .find((task) => task.file.path === first.file.path)
        .deletes.some((task) => task.file.path === vector.file.path),
    );
    assert.deepEqual((await Array.fromAsync(migrated.scan())).sort(compare), [
      row(3),
      row(6),
    ]);
    assert.deepEqual(
      (await Array.fromAsync(migrated.scan({ lineage: true }))).sort(compare),
      visible.sort(compare),
    );
    assert.deepEqual(
      (await Array.fromAsync(migrated.scan({ snapshotId: before }))).sort(
        compare,
      ),
      [row(3), row(6)],
    );
    assert.equal(
      migrated.metadata.snapshots.at(-1).summary.operation,
      'replace',
    );
    assert.equal(
      migrated.metadata.snapshots.at(-1).summary[
        'removed-position-delete-files'
      ],
      '1',
    );
    assert.equal(await migrated.rewritePositionDeleteFiles(), migrated);
    await assert.rejects(
      migrated.rewritePositionDeleteFiles({ expectedSnapshotId: before }),
      CommitConflictError,
    );
  },
);

test(
  'rewrites positional deletes under a retained spec whose source schema has expired',
  async (t) => {
    for (const formatVersion of [2, 3]) {
      await t.test(`format v${formatVersion}`, async (subtest) => {
        let table = await createTable(subtest, 2);
        table = await table.append([row(1), row(2), row(3)]);
        const [data] = await table.planFiles();
        table = await table.deletePositions([
          { path: data.file.path, position: 0n },
        ]);
        const [legacy] = (await table.planFiles())[0].deletes;
        table = await table.updatePartitionSpec([]);
        table = await table.updateSchema({
          ...schema,
          fields: [schema.fields[0]],
        });
        table = await table.append([{ id: 4n }]);
        table = await table.expireSnapshots({
          olderThan: Number.MAX_SAFE_INTEGER,
          retainLast: 1,
        });
        const metadata = structuredClone(table.metadata);
        // Java's clean-expired-metadata retains manifest specs and prunes
        // unused snapshot schemas.
        metadata.schemas = [table.schema];
        await writeFile(
          new URL(table.metadataLocation),
          stringifyIcebergJson(metadata),
        );
        table = await LocalTable.open(table.directory);
        if (formatVersion === 3) {
          table = await table.upgrade(3);
        }
        const expected = [{ id: 2n }, { id: 3n }, { id: 4n }];
        assert.deepEqual(
          (await Array.fromAsync(table.scan())).sort(compare),
          expected,
        );

        table = await table.rewritePositionDeleteFiles({
          paths: [legacy.file.path],
        });
        const tasks = await table.planFiles();
        const [replacement] = tasks.find(
          (task) => task.file.path === data.file.path,
        ).deletes;
        assert.notEqual(replacement.file.path, legacy.file.path);
        assert.equal(
          replacement.file.format,
          formatVersion === 3 ? 'PUFFIN' : 'PARQUET',
        );
        assert.deepEqual(replacement.file.partition, { region: 'east' });
        assert.equal(replacement.dataSequenceNumber, legacy.dataSequenceNumber);
        assert.deepEqual(
          (await Array.fromAsync(table.scan())).sort(compare),
          expected,
        );
        if (formatVersion === 3) {
          const visible = (
            await Array.fromAsync(table.scan({ lineage: true }))
          ).sort(compare);
          assert.equal(
            visible[0]._last_updated_sequence_number,
            data.dataSequenceNumber,
          );
          assert.equal(
            visible[1]._last_updated_sequence_number,
            data.dataSequenceNumber,
          );
          assert.equal(new Set(visible.map((item) => item._row_id)).size, 3);
          assert.ok(visible.every((item) => typeof item._row_id === 'bigint'));
        }
      });
    }
  },
);
