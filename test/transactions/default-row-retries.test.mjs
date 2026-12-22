import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

for (const operation of ['compact', 'update']) {
  test(`${operation} retries a disjoint append`, async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-default-retry-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    let table = await LocalTable.create(path, schema, {
      properties: { 'commit.retry.min-wait-ms': '0' },
    });
    table = await table.append([{ id: 1n }], { format: 'avro' });
    table = await table.append([{ id: 3n }], { format: 'avro' });
    let commits = 0;
    const options = {
      format: 'avro',
      async onProgress(event) {
        if (event.phase === 'commit' && ++commits === 1) {
          await table.append([{ id: 2n }], { format: 'avro' });
        }
      },
    };
    const result =
      operation === 'compact'
        ? await table.compact({ ...options, selection: { rewriteAll: true } })
        : await table.updateWhere(
            { op: 'eq', column: 'id', value: 1n },
            { id: 4n },
            options,
          );
    assert.equal(commits, 2);
    const ids = (await Array.fromAsync(result.scan(), (row) => row.id)).sort();
    assert.deepEqual(
      ids,
      operation === 'compact' ? [1n, 2n, 3n] : [2n, 3n, 4n],
    );
  });
}
