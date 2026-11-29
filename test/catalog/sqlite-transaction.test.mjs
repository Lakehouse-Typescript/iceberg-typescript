import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { CommitConflictError } from '../../dist/entrypoints/table.js';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const namespace = ['batch'];
const ids = ['first', 'second', 'lookup'].map((name) => ({ namespace, name }));
const readRows = async (table) =>
  (await Array.fromAsync(table.scan())).map((row) => row.id);

async function setup(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-transaction-'));
  const database = join(root, 'catalog.db');
  const warehouse = join(root, 'warehouse');
  const writer = await SQLiteCatalog.open(database, { warehouse });
  const reader = await SQLiteCatalog.open(database, { warehouse });
  t.after(async () => {
    writer.close();
    reader.close();
    await rm(root, { recursive: true, force: true });
  });
  writer.createNamespace(namespace);
  const base = await Promise.all(
    ids.map((id, index) =>
      writer.createTable(id, schema, { formatVersion: index + 1 }),
    ),
  );
  return { writer, reader, base, database, warehouse };
}

test(
  'commits changes to multiple SQLite tables and returns handles in declared order',
  async (t) => {
    const { writer, reader, base } = await setup(t);
    let calls = 0;
    let draft;
    const [first, lookup, second] = await writer.transaction(
      [ids[0], ids[2], ids[1]],
      async (tx) => {
        calls++;
        draft = tx;
        await tx.table(ids[0]).append([{ id: 10n }], { format: 'avro' });
        await tx.table(ids[0]).updateProperties({ batch: 'committed' });
        await tx.table(ids[1]).append([{ id: 20n }], { format: 'parquet' });
        assert.deepEqual(await readRows(tx.table(ids[0])), [10n]);
        assert.deepEqual(await readRows(tx.table(ids[2])), []);
        assert.equal(
          (await reader.loadTable(ids[0])).metadataLocation,
          base[0].metadataLocation,
        );
        assert.equal(
          (await reader.loadTable(ids[1])).metadataLocation,
          base[1].metadataLocation,
        );
        assert.throws(
          () => tx.table({ namespace, name: 'other' }),
          /not declared/,
        );
      },
    );
    assert.equal(calls, 1);
    assert.throws(() => draft.table(ids[0]), /transaction is closed/);
    assert.deepEqual(
      [first.metadataVersion, lookup.metadataVersion, second.metadataVersion],
      [1, 0, 1],
    );
    assert.deepEqual(await readRows(await reader.loadTable(ids[0])), [10n]);
    assert.deepEqual(await readRows(await reader.loadTable(ids[1])), [20n]);
    assert.equal(first.metadata.properties.batch, 'committed');
    assert.equal(first.metadata['snapshot-log'].length, 1);
    assert.deepEqual(
      first.metadata['metadata-log'].map((item) => item['metadata-file']),
      [base[0].metadataLocation],
    );
    assert.equal(lookup.metadataLocation, base[2].metadataLocation);
    await assert.rejects(
      writer.transaction([ids[0], ids[0]], () =>
        assert.fail('duplicate table ran callback'),
      ),
      /declared twice/,
    );
    await assert.rejects(
      writer.transaction([{ namespace, name: 'missing' }], () =>
        assert.fail('missing table ran callback'),
      ),
      /No such SQLite catalog table/,
    );
    const [noChange] = await writer.transaction([ids[0]], () => {});
    assert.equal(noChange.metadataLocation, first.metadataLocation);
  },
);

test(
  'a changed read-only table rejects the batch and a callback failure removes staged files',
  async (t) => {
    const { writer, reader, base, warehouse } = await setup(t);
    const before = (await readdir(warehouse, { recursive: true }))
      .filter((name) => /\.(avro|parquet|json)$/.test(name))
      .sort();
    await assert.rejects(
      writer.transaction(ids, async (tx) => {
        await tx.table(ids[0]).append([{ id: 10n }], { format: 'avro' });
        await tx.table(ids[1]).append([{ id: 20n }], { format: 'parquet' });
        const lookup = await reader.loadTable(ids[2]);
        await lookup.updateProperties({ changed: 'concurrently' });
      }),
      CommitConflictError,
    );
    const tables = await Promise.all(ids.map((id) => reader.loadTable(id)));
    assert.deepEqual(
      tables.slice(0, 2).map((table) => table.metadataLocation),
      base.slice(0, 2).map((table) => table.metadataLocation),
    );
    assert.equal(tables[2].metadata.properties.changed, 'concurrently');

    const paths = () =>
      readdir(warehouse, { recursive: true }).then((names) =>
        names.filter((name) => /\.(avro|parquet|json)$/.test(name)).sort(),
      );
    const afterConflict = await paths();
    assert.equal(afterConflict.length, before.length + 1);
    await assert.rejects(
      writer.transaction(ids.slice(0, 2), async (tx) => {
        await tx.table(ids[0]).append([{ id: 30n }], { format: 'avro' });
        await tx.table(ids[1]).append([{ id: 40n }], { format: 'parquet' });
        throw new Error('callback failed');
      }),
      /callback failed/,
    );
    assert.deepEqual(await paths(), afterConflict);
  },
);

test(
  'rolls back the first SQLite pointer when the second update fails inside SQL',
  async (t) => {
    const { writer, reader, base, database, warehouse } = await setup(t);
    const external = new DatabaseSync(database);
    try {
      external.exec(
        'CREATE TRIGGER fail_second BEFORE UPDATE OF metadata_location ' +
          'ON iceberg_tables ' +
          ("WHEN OLD.table_name = 'second' BEGIN SELECT RAISE(ABORT, " +
            "'second pointer update failed'); END"),
      );
    } finally {
      external.close();
    }
    const paths = () =>
      readdir(warehouse, { recursive: true }).then((names) =>
        names.filter((name) => /\.(avro|parquet|json)$/.test(name)).sort(),
      );
    const initial = await paths();
    await assert.rejects(
      writer.transaction(ids.slice(0, 2), async (tx) => {
        await tx.table(ids[0]).append([{ id: 10n }], { format: 'avro' });
        await tx.table(ids[1]).append([{ id: 20n }], { format: 'avro' });
      }),
      /second pointer update failed/,
    );
    assert.equal(
      (await reader.loadTable(ids[0])).metadataLocation,
      base[0].metadataLocation,
    );
    assert.equal(
      (await reader.loadTable(ids[1])).metadataLocation,
      base[1].metadataLocation,
    );
    assert.deepEqual(await paths(), initial);
  },
);

test(
  'retains a staged data file referenced by another table after source expiration',
  async (t) => {
    const { writer, reader } = await setup(t);
    const source = ids[1];
    const target = ids[2];
    let dataPath;
    await writer.transaction([source, target], async (tx) => {
      await tx.table(source).append([{ id: 71n }], { format: 'avro' });
      const [task] = await tx.table(source).planFiles();
      dataPath = task.file.path;
      const descriptor = await tx
        .table(target)
        .describeDataFile(fileURLToPath(dataPath));
      await tx.table(target).appendFiles([descriptor]);
      await tx.table(source).removeFiles([dataPath]);
      await tx.table(source).expireSnapshots({
        olderThan: Date.now() + 60_000,
        retainLast: 1,
        cleanupLevel: 'all',
      });
    });
    const finishedSource = await reader.loadTable(source);
    assert.equal(finishedSource.metadata.snapshots.length, 1);
    assert.deepEqual(await readRows(finishedSource), []);
    assert.deepEqual(await readRows(await reader.loadTable(target)), [71n]);
    assert.ok((await stat(fileURLToPath(dataPath))).isFile());
  },
);
