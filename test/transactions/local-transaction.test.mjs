import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const ids = async (table, options) =>
  (await Array.fromAsync(table.scan({ ...options, columns: ['id'] })))
    .map((row) => row.id)
    .sort();

async function create(t, formatVersion = 3) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-local-transaction-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const table = await LocalTable.create(dir, schema, { formatVersion });
  return table.append([{ id: 1n }]);
}

const list = (table) => readdir(table.directory, { recursive: true });

for (const version of [1, 2, 3]) {
  test(`publishes v${version} schema and data changes in one metadata version`,
    async (t) => {
    const table = await create(t, version);
    const published = selectSnapshot(table.metadata);
    let intermediate;
    let closed;
    const extended = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'region', type: 'string', required: false },
      ],
    };
    const committed = await table.transaction(async (tx) => {
      await tx.table.updateSchema(extended);
      await tx.table.append([{ id: 2n, region: 'west' }], { format: 'avro' });
      const staged = tx.table;
      intermediate = selectSnapshot(staged.metadata);
      assert.deepEqual(await ids(staged), [1n, 2n]);
      assert.equal(staged.schema.fields.at(-1).name, 'region');
      const outside = await LocalTable.open(table.directory);
      assert.equal(outside.metadataVersion, table.metadataVersion);
      assert.deepEqual(outside.schema, schema);
      assert.deepEqual(await ids(outside), [1n]);
      await tx.table.deleteWhere({ op: 'eq', column: 'id', value: 1n });
      await tx.table.updateProperties({ owner: 'analytics' });
      assert.equal(await staged.refresh(), tx.table);
      closed = tx;
    });
    assert.throws(() => closed.table, /transaction is closed/);
    assert.equal(committed.metadataVersion, table.metadataVersion + 1);
    assert.equal(committed.metadata.properties.owner, 'analytics');
    assert.deepEqual(await Array.fromAsync(committed.scan()), [
      { id: 2n, region: 'west' },
    ]);
    assert.deepEqual(
      await ids(committed, { snapshotId: intermediate['snapshot-id'] }),
      [1n, 2n],
    );
    assert.equal(
      committed.metadata['metadata-log'].length,
      table.metadata['metadata-log'].length + 1,
    );
    assert.deepEqual(committed.metadata['metadata-log'].at(-1), {
      'timestamp-ms': table.metadata['last-updated-ms'],
      'metadata-file': table.metadataLocation,
    });
    assert.deepEqual(
      committed.metadata['snapshot-log'].map((entry) => entry['snapshot-id']),
      [published['snapshot-id'], committed.metadata['current-snapshot-id']],
    );
    const time = committed.metadata['last-updated-ms'];
    assert.deepEqual(await ids(committed, { asOf: time - 1 }), [1n]);
    assert.deepEqual(await ids(committed, { asOf: time }), [2n]);
    const latest = await LocalTable.open(table.directory);
    assert.equal(latest.metadataLocation, committed.metadataLocation);
  });
}

test(
  'removes staged files after a callback failure and returns the original handle on an empty transaction',
  async (t) => {
    const table = await create(t);
    const before = (await list(table)).sort();
    const reason = new Error('reject staged data');
    await assert.rejects(
      table.transaction(async (tx) => {
        await tx.table.append([{ id: 2n }]);
        await tx.table.deleteWhere({ op: 'eq', column: 'id', value: 1n });
        await tx.table.writePartitionStatistics();
        throw reason;
      }),
      (error) => error === reason,
    );
    assert.deepEqual((await list(table)).sort(), before);
    assert.equal(
      await table.transaction(async (tx) => {
        await tx.table.append([]);
      }),
      table,
    );
    assert.deepEqual(await ids(await LocalTable.open(table.directory)), [1n]);
  },
);

test(
  'loses a metadata race without replaying the callback or deleting the winning transaction files',
  async (t) => {
    const table = await create(t);
    const before = new Set(await list(table));
    const stagedFiles = new Set();
    let invocations = 0;
    await assert.rejects(
      table.transaction(async (tx) => {
        invocations++;
        await tx.table.append([{ id: 2n }]);
        for (const path of await list(table)) {
          if (!before.has(path)) {
            stagedFiles.add(path);
          }
        }
        await table.append([{ id: 3n }]);
      }),
      CommitConflictError,
    );
    assert.equal(invocations, 1);
    const after = await LocalTable.open(table.directory);
    assert.equal(after.metadataVersion, table.metadataVersion + 1);
    assert.deepEqual(await ids(after), [1n, 3n]);
    assert.ok(stagedFiles.size > 0);
    assert.ok((await list(table)).every((path) => !stagedFiles.has(path)));
  },
);

test(
  'keeps reused manifests and cleans statistics and snapshot lists superseded within the transaction',
  async (t) => {
    const table = await create(t);
    let firstList;
    let firstStats;
    const stat = {
      type: 'example-stat',
      fields: [1],
      data: Buffer.from('first'),
    };
    const result = await table.transaction(async (tx) => {
      await tx.table.append([{ id: 2n }]);
      firstList = selectSnapshot(tx.table.metadata)['manifest-list'];
      await tx.table.append([{ id: 3n }]);
      await tx.table.expireSnapshots({
        olderThan: Date.now() + 100_000,
        retainLast: 1,
      });
      await tx.table.writeTableStatistics([stat]);
      firstStats = tx.table.metadata.statistics[0]['statistics-path'];
      await tx.table.writeTableStatistics([
        { ...stat, data: Buffer.from('latest') },
      ]);
    });
    await assert.rejects(localFileIO.read(firstList), { code: 'ENOENT' });
    await assert.rejects(localFileIO.read(firstStats), { code: 'ENOENT' });
    assert.deepEqual(await ids(result), [1n, 2n, 3n]);
    const statistics = await result.readTableStatistics();
    assert.equal(
      Buffer.from(await statistics.readBlob(0)).toString(),
      'latest',
    );
  },
);
