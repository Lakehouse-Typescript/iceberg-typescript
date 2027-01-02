import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'label', type: 'string', required: false },
  ],
};
const row = (id, label = null) => ({ id: BigInt(id), label });
const head = (table) => selectSnapshot(table.metadata)['snapshot-id'];
const changes = (table, options) => Array.fromAsync(table.scanChanges(options));
const image = (type, snapshotId, ordinal, row) => ({
  type,
  snapshotId,
  ordinal,
  row,
});

async function local(t, formatVersion, properties) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-changelog-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return LocalTable.create(dir, schema, { formatVersion, properties });
}

test(
  'cancels v1 carry-overs per commit before projection and retains duplicate multiplicity',
  async (t) => {
    let table = await local(t, 1);
    assert.deepEqual(await changes(table), []);
    table = await table.append(
      [row(1, 'same'), row(1, 'same'), row(2, 'original')],
      { format: 'avro' },
    );
    const start = head(table);
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 2n },
      { label: 'updated' },
    );
    const updated = head(table);
    table = await table.compact({ selection: { rewriteAll: true } });
    table = await table.replacePartitions([row(1, 'same'), row(2, 'updated')]);
    const overwrite = head(table);
    const range = { fromSnapshotExclusive: start };
    assert.deepEqual(await changes(table, range), [
      image('DELETE', updated, 0, row(2, 'original')),
      image('INSERT', updated, 0, row(2, 'updated')),
      image('DELETE', overwrite, 1, row(1, 'same')),
    ]);
    assert.deepEqual(
      await changes(table, {
        ...range,
        columns: ['id'],
        where: { op: 'eq', column: 'id', value: 2n },
      }),
      [
        image('DELETE', updated, 0, { id: 2n }),
        image('INSERT', updated, 0, { id: 2n }),
      ],
    );
    assert.deepEqual(
      await changes(table, {
        ...range,
        filter: (row) => row.label === 'updated',
      }),
      [image('INSERT', updated, 0, row(2, 'updated'))],
    );
    assert.deepEqual(
      await changes(table, { ...range, mode: 'file', toSnapshot: updated }),
      [
        image('DELETE', updated, 0, row(1, 'same')),
        image('DELETE', updated, 0, row(1, 'same')),
        image('DELETE', updated, 0, row(2, 'original')),
        image('INSERT', updated, 0, row(1, 'same')),
        image('INSERT', updated, 0, row(1, 'same')),
        image('INSERT', updated, 0, row(2, 'updated')),
      ],
    );
  },
);

test(
  'labels update pairs by identifiers before applying projection and filters',
  async (t) => {
    let table = await local(t, 3, { 'write.update.mode': 'merge-on-read' });
    table = await table.updateSchema({
      ...table.schema,
      'identifier-field-ids': [1],
    });
    table = await table.append([row(1, 'kept'), row(2, 'original')]);
    const start = head(table);
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 2n },
      { label: 'updated' },
    );
    const updated = head(table);
    table = await table.append([row(2, 'next snapshot')]);
    const appended = head(table);
    const range = { fromSnapshotExclusive: start };
    const expected = [
      image('UPDATE_BEFORE', updated, 0, row(2, 'original')),
      image('UPDATE_AFTER', updated, 0, row(2, 'updated')),
      image('INSERT', appended, 1, row(2, 'next snapshot')),
    ];
    assert.deepEqual(
      await changes(table, { ...range, computeUpdates: true }),
      expected,
    );
    assert.deepEqual(
      await changes(table, { ...range, computeUpdates: true, limit: 1 }),
      expected.slice(0, 1),
    );
    assert.deepEqual(
      await changes(table, { ...range, computeUpdates: true, limit: 2 }),
      expected.slice(0, 2),
    );
    assert.deepEqual(
      await changes(table, { ...range, identifierColumns: ['id'] }),
      expected,
    );
    assert.deepEqual(
      await changes(table, {
        ...range,
        computeUpdates: true,
        columns: ['id'],
        where: { op: 'eq', column: 'label', value: 'updated' },
      }),
      [image('UPDATE_AFTER', updated, 0, { id: 2n })],
    );
    await assert.rejects(
      changes(table, { ...range, computeUpdates: true, mode: 'file' }),
      /require logical mode/,
    );
    table = await table.replacePartitions([
      row(1, 'kept'),
      row(2, 'first'),
      row(2, 'second'),
    ]);
    await assert.rejects(
      changes(table, { fromSnapshotExclusive: appended, computeUpdates: true }),
      /duplicate identifier values/,
    );
  },
);

test(
  'applies one changelog limit after diffing, filtering, and across snapshots',
  async (t) => {
    let table = await local(t, 2);
    table = await table.append([row(1), row(2), row(3)]);
    const start = head(table);
    const [{ file: { path } }] = await table.planFiles();
    table = await table.deletePositions([{ path, position: 0n }]);
    const deletion = head(table);
    const range = { fromSnapshotExclusive: start };
    assert.deepEqual(await changes(table, { ...range, limit: 1 }), [
      image('DELETE', deletion, 0, row(1)),
    ]);
    assert.deepEqual(await changes(table, { ...range, limit: 0 }), []);

    table = await table.append([row(4)]);
    const appended = head(table);
    assert.deepEqual(await changes(table, { ...range, limit: 2 }), [
      image('DELETE', deletion, 0, row(1)),
      image('INSERT', appended, 1, row(4)),
    ]);
    assert.deepEqual(
      await changes(table, {
        ...range,
        limit: 1,
        filter: (value) => value.id === 4n,
      }),
      [image('INSERT', appended, 1, row(4))],
    );
  },
);

test(
  'finds v2 position and equality deletes and excludes previously deleted rows from later file removals',
  async (t) => {
    let table = await local(t, 2);
    table = await table.append([row(1), row(2), row(3)]);
    const start = head(table);
    const file = (await table.planFiles())[0].file.path;
    table = await table.deletePositions([{ path: file, position: 1n }]);
    const position = head(table);
    table = await table.deleteEqual(['id'], [{ id: 3n }]);
    const equality = head(table);
    table = await table.removeFiles([file]);
    const removal = head(table);
    table = await table.append([row(2)]);
    const appended = head(table);
    assert.deepEqual(await changes(table, { fromSnapshotExclusive: start }), [
      image('DELETE', position, 0, row(2)),
      image('DELETE', equality, 1, row(3)),
      image('DELETE', removal, 2, row(1)),
      image('INSERT', appended, 3, row(2)),
    ]);
  },
);

test(
  'reads v3 deletion-vector updates on the requested branch and preserves before-and-after lineage',
  async (t) => {
    let table = await local(t, 3, {
      'write.delete.mode': 'merge-on-read',
      'write.update.mode': 'merge-on-read',
    });
    table = await table.append([row(1), row(2), row(3)]);
    const start = head(table);
    table = await table.setRef('draft', start);
    table = await table.setRef('start', start, 'tag');
    table = await table.append([row(4)]);
    table = await table.deleteWhere(
      { op: 'eq', column: 'id', value: 1n },
      { branch: 'draft' },
    );
    const deletion = selectSnapshot(table.metadata, { ref: 'draft' })[
      'snapshot-id'
    ];
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 2n },
      { id: 20n },
      { branch: 'draft' },
    );
    const update = selectSnapshot(table.metadata, { ref: 'draft' });
    table = await table.setRef('reviewed', update['snapshot-id'], 'tag');
    table = await table.compact({
      selection: { rewriteAll: true },
      branch: 'draft',
    });
    await assert.rejects(
      changes(table, { fromSnapshotExclusive: 'reviewed' }),
      /not an ancestor/,
    );
    const options = {
      fromSnapshotExclusive: 'start',
      toSnapshot: 'reviewed',
      branch: 'draft',
      columns: ['id'],
      lineage: true,
    };
    const lineage = (id, rowId, sequence) => ({
      id,
      _row_id: rowId,
      _last_updated_sequence_number: sequence,
    });
    assert.deepEqual(await changes(table, options), [
      image('DELETE', deletion, 0, lineage(1n, 0n, 1n)),
      image('DELETE', update['snapshot-id'], 1, lineage(2n, 1n, 1n)),
      image(
        'INSERT',
        update['snapshot-id'],
        1,
        lineage(20n, 1n, update['sequence-number']),
      ),
    ]);
    assert.deepEqual(
      await changes(table, {
        fromSnapshotInclusive: 'reviewed',
        branch: 'draft',
      }),
      [
        image('DELETE', update['snapshot-id'], 0, row(2)),
        image('INSERT', update['snapshot-id'], 0, row(20)),
      ],
    );
  },
);

test(
  'keeps unchanged data files unopened and rejects a missing before-image boundary',
  async (t) => {
    let table = await local(t, 2);
    table = await table.append([row(1)]);
    const first = head(table);
    const unchanged = (await table.planFiles())[0].file.path;
    table = await table.append([row(2)]);
    const second = head(table);
    const observed = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      async read(path) {
        assert.notEqual(path, unchanged);
        return localFileIO.read(path);
      },
      async readRange(path, offset, length) {
        assert.notEqual(path, unchanged);
        return localFileIO.readRange(path, offset, length);
      },
    });
    assert.deepEqual(
      await changes(observed, { fromSnapshotExclusive: first }),
      [image('INSERT', second, 0, row(2))],
    );
    const cutoff = Date.now() + 1000;
    table = await table.expireSnapshots({
      now: cutoff,
      olderThan: cutoff,
      retainLast: 1,
    });
    assert.equal(table.metadata.snapshots.length, 1);
    await assert.rejects(
      changes(table, { fromSnapshotExclusive: first }),
      /requires the retained parent snapshot/,
    );
    await assert.rejects(
      changes(table),
      /requires the retained parent snapshot/,
    );
  },
);

test('logical changes distinguish replaced rows by lineage', async (t) => {
  let table = await local(t, 3);
  table = await table.append([row(1), row(1)]);
  const start = head(table);
  table = await table.replacePartitions([row(1)]);
  const range = { fromSnapshotExclusive: start };
  const events = await changes(table, { ...range, lineage: true });
  assert.deepEqual(events.map(({ type, row }) => [type, row._row_id]), [
    ['DELETE', 0n], ['DELETE', 1n], ['INSERT', 2n],
  ]);
  assert.equal((await changes(table, range)).length, 1);
});
