import assert from 'node:assert/strict';
import { readdir, writeFile } from 'node:fs/promises';
import { test } from 'node:test';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { encodeSingleValue } from '../../dist/metrics/index.js';
import { positionSchema } from '../../dist/scan/deletes.js';
import { create, current, ids, schema, values }
  from '../v4/snapshot-fixture.mjs';

for (const version of [1, 2, 3, 4]) {
  test(`v${version} previews and repairs file metrics while retaining data`,
    async (t) => {
      let table = await create(t, version);
      const location = new URL(table.metadata.location + '/data.parquet');
      const original = encodeParquet(schema, values([5, 6, 7, 8, 9, 10, 11]));
      await writeFile(location, original);
      table = await table.appendFiles([{
        path: location.href,
        format: 'PARQUET',
        recordCount: 7n,
        fileSize: BigInt(original.length),
        lowerBounds: new Map([[1, encodeSingleValue('int', -42)]]),
      }], { trustFileMetadata: true });
      const repairedData = encodeParquet(schema, values([5, 6, 7]));
      await writeFile(location, repairedData);
      const before = current(table)['snapshot-id'];
      const metadata = new URL('metadata/', table.metadata.location + '/');
      const previousFiles = (await readdir(metadata)).sort();
      const options = { repairColumnMetrics: true, expectedSnapshotId: before };
      const preview = await table.repairFileMetrics(options);
      assert.equal(preview.dryRun, true);
      assert.equal(preview.table, table);
      assert.deepEqual((await readdir(metadata)).sort(), previousFiles);
      assert.equal(preview.entries.length, 1);
      assert.equal(preview.manifests.length, 1);
      assert.equal(preview.entries[0].path, location.href);
      for (const metric of ['recordCount', 'fileSize', 'lowerBounds']) {
        assert.ok(preview.entries[0].fields.includes(metric), metric);
      }
      assert.deepEqual(preview.skipped, []);
      const applied = await table.repairFileMetrics({
        ...options, dryRun: false,
      });
      assert.equal(applied.dryRun, false);
      assert.deepEqual(applied.entries, preview.entries);
      assert.notEqual(current(applied.table)['snapshot-id'], before);
      const [{ file }] = await applied.table.planFiles();
      assert.equal(file.path, location.href);
      assert.equal(file.recordCount, 3n);
      assert.equal(file.fileSize, BigInt(repairedData.length));
      assert.deepEqual(
        Buffer.from(file.lowerBounds.get(1)), encodeSingleValue('int', 5),
      );
      assert.deepEqual(await ids(applied.table), [5, 6, 7]);
      assert.equal(current(applied.table).summary['total-records'], '3');
      assert.deepEqual((await applied.table.repairFileMetrics({
        repairColumnMetrics: true,
      })).entries, []);
    },
  );
}

test('repairs a position delete file without changing its commit sequence',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append(values([1, 2, 3]));
    const [{ file: data }] = await table.planFiles();
    table = await table.deletePositions([{ path: data.path, position: 0n }]);
    const [original] = (await table.planFiles())[0].deletes;
    const bytes = encodeParquet(positionSchema, [
      { file_path: data.path, pos: 0n },
      { file_path: data.path, pos: 1n },
    ]);
    await writeFile(new URL(original.file.path), bytes);
    const { table: fixed, entries } = await table.repairFileMetrics({
      repairColumnMetrics: true,
      dryRun: false,
    });
    assert.equal(entries.length, 1);
    assert.equal(entries[0].path, original.file.path);
    const [updated] = (await fixed.planFiles())[0].deletes;
    assert.equal(updated.file.recordCount, 2n);
    assert.equal(updated.file.fileSize, BigInt(bytes.length));
    assert.equal(updated.dataSequenceNumber, original.dataSequenceNumber);
    assert.equal(current(fixed).summary['total-position-deletes'], '2');
    assert.deepEqual(await ids(fixed), [3]);
  },
);

for (const attachment of ['column file', 'deletion vector']) {
  test(`v4 skips repairs that misalign a ${attachment}`, async (t) => {
    let table = await create(t, 4);
    table = await table.append(values([1, 2, 3]));
    const [{ file }] = await table.planFiles();
    table = attachment === 'column file'
      ? await table.updateWhere(
          { op: 'eq', column: 'id', value: 1 },
          { id: 10 },
          { columnFiles: true },
        )
      : await table.deletePositions([{ path: file.path, position: 2n }]);
    await writeFile(
      new URL(file.path), encodeParquet(schema, values([1, 2])),
    );
    const result = await table.repairFileMetrics({ dryRun: false });
    assert.equal(result.table, table);
    assert.deepEqual(result.entries, []);
    assert.deepEqual(result.skipped, [{
      path: file.path, reason: 'position-aligned-files',
    }]);
  });
}

test('v4 repairs a row count when the deletion vector still fits', async (t) => {
  let table = await create(t, 4);
  table = await table.append(values([1, 2, 3]));
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 0n }]);
  await writeFile(new URL(file.path), encodeParquet(schema, values([1, 2])));
  const result = await table.repairFileMetrics({ dryRun: false });
  assert.equal(result.entries.length, 1);
  assert.deepEqual(result.skipped, []);
  assert.deepEqual(await ids(result.table), [2]);
});
