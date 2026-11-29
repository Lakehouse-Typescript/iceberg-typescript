import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FileContent } from '../../dist/manifests/index.js';
import { create, current, ids, values } from '../v4/snapshot-fixture.mjs';

for (const version of [3, 4]) {
  test(`v${version} converts selected equality deletes and merges existing DVs`,
    async (t) => {
      let table = await create(t, 2);
      table = await table.append(values([1, 2, 3, 4]));
      const [{ file: original }] = await table.planFiles();
      table = await table.deleteEqual(['id'], values([1]));
      const [one] = (await table.planFiles())[0].deletes;
      table = await table.deleteEqual(['id'], values([2]));
      table = await table.append(values([1, 5]));
      table = await table.upgrade(version);
      table = await table.deletePositions([
        { path: original.path, position: 2n },
      ]);
      const before = current(table)['snapshot-id'];
      assert.deepEqual(await ids(table), [1, 4, 5]);
      await assert.rejects(table.convertEqualityDeletes({
        expectedSnapshotId: before + 1n,
      }), { icebergCode: 'COMMIT_CONFLICT' });
      await assert.rejects(table.convertEqualityDeletes({
        paths: [original.path],
      }), { icebergCode: 'INVALID_ARGUMENT' });

      table = await table.convertEqualityDeletes({ paths: [one.file.path] });
      const planned = await table.planFiles();
      assert.equal(planned.length, 2);
      const base = planned.find(({ file }) => file.path === original.path);
      assert.equal(base.deletes.length, 2);
      const vector = base.deletes.find(({ file }) => file.format === 'PUFFIN');
      assert.equal(vector.file.recordCount, 2n);
      assert.deepEqual(await ids(table), [1, 4, 5]);

      table = await table.convertEqualityDeletes();
      const converted = await table.planFiles();
      const format = ({ file }) => [file.path, file.recordCount];
      assert.deepEqual(
        converted.map(format).sort(), planned.map(format).sort(),
      );
      assert.ok(converted.every(({ deletes }) => deletes.every(
        ({ file }) => file.content === FileContent.PositionDeletes,
      )));
      assert.deepEqual(await ids(table), [1, 4, 5]);
      assert.deepEqual(await ids(table, { snapshotId: before }), [1, 4, 5]);
      assert.equal((await table.convertEqualityDeletes()), table);
    },
  );
}
