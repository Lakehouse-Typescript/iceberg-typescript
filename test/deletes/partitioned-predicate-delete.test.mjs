import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'score', type: 'int', required: true },
  ],
};
const partitionSpec = {
  'spec-id': 0,
  fields: [{
    'source-id': 1, 'field-id': 1000, name: 'bucket', transform: 'bucket[4]',
  }],
};

for (const formatVersion of [2, 3]) {
  test(`v${formatVersion} deletes across bucket partitions`, async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-bucket-delete-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    let table = await LocalTable.create(root, schema, {
      formatVersion,
      partitionSpec,
      properties: {
        'write.delete.mode': 'merge-on-read',
        'commit.manifest-merge.enabled': 'false',
      },
    });
    const count = 24_000;
    const score = (id) => ((id * 1_103_515_245) >>> 0) % 100;
    for (let start = 0; start < count; start += 8_000) {
      table = await table.append(Array.from({ length: 8_000 }, (_, index) => {
        const id = start + index;
        return { id, score: score(id) };
      }));
    }
    table = await table.deleteWhere({ op: 'lt', column: 'score', value: 14 });
    const remaining = new Set();
    for await (const { id, score: value } of table.scan()) {
      assert.equal(value, score(id));
      assert.ok(value >= 14, `matching row ${id} remained visible`);
      assert.equal(remaining.has(id), false);
      remaining.add(id);
    }
    for (let id = 0; id < count; id++) {
      assert.equal(remaining.has(id), score(id) >= 14);
    }
    const tasks = await table.planFiles();
    const buckets = new Set(tasks.map(({ file }) => file.partition.bucket));
    assert.equal(buckets.size, 4);
    assert.ok(tasks.every(({ deletes }) => deletes.length > 0));

    table = await table.deleteWhere({ op: 'gte', column: 'score', value: 90 });
    for await (const { id } of table.scan()) {
      assert.ok(score(id) >= 14 && score(id) < 90);
      assert.equal(remaining.delete(id), true);
    }
    assert.ok([...remaining].every((id) => score(id) >= 90));
  });
}
