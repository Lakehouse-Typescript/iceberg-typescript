import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

test('local expiry replans after a stale commit using default retries', async () => {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-expiry-retry-'));
  try {
    let table = await LocalTable.create(path, schema);
    table = await table.append([{ id: 1n }], { format: 'avro' });
    table = await table.append([{ id: 2n }], { format: 'avro' });
    const stale = await LocalTable.open(path);
    table = await table.append([{ id: 3n }], { format: 'avro' });
    const expired = await stale.expireSnapshots({
      olderThan: Date.now() + 10_000,
      retainLast: 1,
    });
    assert.equal(
      expired.metadata['current-snapshot-id'],
      table.metadata['current-snapshot-id'],
    );
    assert.equal(expired.metadata.snapshots.length, 1);
    assert.equal(
      (await LocalTable.open(path)).metadata['current-snapshot-id'],
      table.metadata['current-snapshot-id'],
    );
  } finally {
    await rm(path, { recursive: true, force: true });
  }
});

test('local expiry respects an explicit zero retry count', async () => {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-expiry-no-retry-'));
  try {
    let table = await LocalTable.create(path, schema, {
      properties: { 'commit.retry.num-retries': '0' },
    });
    table = await table.append([{ id: 1n }], { format: 'avro' });
    table = await table.append([{ id: 2n }], { format: 'avro' });
    const stale = await LocalTable.open(path);
    await table.append([{ id: 3n }], { format: 'avro' });
    await assert.rejects(
      stale.expireSnapshots({ olderThan: Date.now() + 10_000, retainLast: 1 }),
      (error) => error.icebergCode === 'COMMIT_CONFLICT',
    );
  } finally {
    await rm(path, { recursive: true, force: true });
  }
});

test('expiry cleanup replans after an append and preserves live files', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-expiry-cleanup-retry-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  let table = await LocalTable.create(path, schema);
  table = await table.append([{ id: 1n }], { format: 'avro' });
  table = await table.replacePartitions([{ id: 2n }], { format: 'avro' });
  const stale = table;
  table = await table.append([{ id: 3n }], { format: 'avro' });
  const expired = await stale.expireSnapshots({
    olderThan: Date.now() + 10_000,
    retainLast: 1,
    cleanupLevel: 'all',
  });
  assert.equal(
    expired.metadata['current-snapshot-id'],
    table.metadata['current-snapshot-id'],
  );
  assert.deepEqual(
    (await Array.fromAsync(expired.scan())).map(({ id }) => id).sort(),
    [2n, 3n],
  );
});
