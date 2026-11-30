import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { stringifyIcebergJson } from '../../dist/index.js';

const id = { id: 1, name: 'id', type: 'long', required: true };
const partitionSource = { id: 2, name: 'p', type: 'int', required: true };
const schema = (fields) => ({ type: 'struct', 'schema-id': 0, fields });
const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'p', transform: 'identity' },
  ],
};
const compare = (left, right) => {
  if (left.id < right.id) {
    return -1;
  }
  if (left.id > right.id) {
    return 1;
  }
  return 0;
};
const scan = async (table, options) =>
  (await Array.fromAsync(table.scan(options))).sort(compare);

for (const formatVersion of [2, 3]) {
  test(`writes v${formatVersion
    } position deletes using the layout of each historical data file`, async (
    t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-historical-position-deletes-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    let table = await LocalTable.create(root, schema([id, partitionSource]), {
      formatVersion: 2,
      partitionSpec,
      properties: {
        'write.delete.mode': 'merge-on-read',
        'commit.manifest-merge.enabled': 'false',
      },
    });
    table = await table.append([1n, 2n, 3n, 4n].map((id) => ({ id, p: 7 })));
    const [old] = await table.planFiles();
    table = await table.deletePositions([
      { path: old.file.path, position: 0n },
    ]);
    const taggedSchema = formatVersion === 3 ? table.schema : undefined;
    if (taggedSchema) {
      table = await table.setRef(
        'before-promotion',
        table.metadata['current-snapshot-id'],
        'tag',
      );
    }
    table = await table.updateSchema(
      schema([id, { ...partitionSource, type: 'long' }]),
    );
    table = await table.append(
      [5n, 6n, 7n, 8n].map((id) => ({ id, p: 3_000_000_000n })),
    );
    const wide = (await table.planFiles()).find(
      (task) => task.file.path !== old.file.path,
    );
    assert.equal(wide.specId, old.specId);
    table = await table.deletePositions([
      { path: wide.file.path, position: 0n },
    ]);
    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema(schema([id]));
    table = await table.append([{ id: 9n }]);
    table = await table.expireSnapshots({
      olderThan: Number.MAX_SAFE_INTEGER,
      retainLast: 1,
    });
    const metadata = structuredClone(table.metadata);
    metadata.schemas = taggedSchema
      ? [taggedSchema, table.schema]
      : [table.schema];
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(root);
    if (formatVersion === 3) {
      table = await table.upgrade(3);
    }

    const ref = 'audit';
    table = await table.setRef(ref, table.metadata['current-snapshot-id']);
    const historical = await table.planFiles({ ref });
    assert.equal(
      historical.find((task) => task.file.path === old.file.path).file.partition
        .p,
      7,
    );
    assert.equal(
      historical.find((task) => task.file.path === wide.file.path).file
        .partition.p,
      3_000_000_000n,
    );
    const before = await scan(table);
    const positions = [old, wide].map(({ file }) => ({
      path: file.path,
      position: 1n,
    }));
    const data = join(root, 'data');
    const existingFiles = (await readdir(data, { recursive: true })).sort();
    const cancelled = new Error('Cancel historical delete');
    await assert.rejects(
      table.deletePositions(positions, {
        branch: ref,
        onProgress({ phase }) {
          if (phase === 'commit') {
            throw cancelled;
          }
        },
      }),
      cancelled,
    );
    assert.deepEqual(
      (await readdir(data, { recursive: true })).sort(),
      existingFiles,
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    table = await table.deletePositions(positions, { branch: ref });
    const snapshotId = table.metadata.refs[ref]['snapshot-id'];
    assert.deepEqual(
      (await scan(table, { ref })).map((row) => row.id),
      [3n, 4n, 7n, 8n, 9n],
    );
    const tasks = await table.planFiles({ ref });
    const written = [old, wide].map(
      (input) =>
        tasks
          .find((task) => task.file.path === input.file.path)
          .deletes.find((deletion) => deletion.snapshotId === snapshotId).file,
    );
    assert.deepEqual(
      written.map((file) => file.partition.p),
      [7, 3_000_000_000n],
    );
    if (formatVersion === 3) {
      assert.equal(written[0].path, written[1].path);
      assert.notEqual(written[0].contentOffset, written[1].contentOffset);
    } else {
      assert.ok(written[0].path.includes('/p=7/'));
      assert.ok(written[1].path.includes('/p=3000000000/'));
    }

    const retained = (
      await scan(table, { ref, lineage: formatVersion === 3 })
    ).filter((row) => row.id !== 3n && row.id !== 7n);
    table = await table.deleteWhere(
      { op: 'in', column: 'id', values: [3n, 7n] },
      { branch: ref },
    );
    assert.deepEqual(
      await scan(table, { ref, lineage: formatVersion === 3 }),
      retained,
    );
    assert.deepEqual(
      (await scan(table, { ref })).map((row) => row.id),
      [4n, 8n, 9n],
    );
    assert.deepEqual(await scan(table), before);
  });
}
