import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { prepareUpdate } from '../../dist/write/update.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'value', type: 'long', required: true },
    { id: 3, name: 'label', type: 'string', required: false },
  ],
};
const initial = [
  { id: 1, value: 10n, label: 'one' },
  { id: 2, value: 20n, label: 'two' },
  { id: 3, value: 30n, label: 'three' },
];
const eq = (id) => ({ op: 'eq', column: 'id', value: id });
const lineageSequenceId = 2147483539;
const lineageTimestampId = 2147483538;
const timestamp = (snapshot) => BigInt(snapshot['timestamp-ms']) * 1000n;

async function create(t, options = {}) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-column-update-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return {
    dir,
    table: await LocalTable.create(dir, schema, {
      formatVersion: 4,
      ...options,
    }),
  };
}

test(
  'v4 column updates retain the base, exact deletes, effective overlays, and lineage',
  async (t) => {
    const { dir, table } = await create(t);
    let current = await table.append(initial);
    const [before] = await current.planFiles();
    const origin = selectSnapshot(current.metadata);
    current = await current.deletePositions([
      { path: before.file.path, position: 1n },
    ]);
    const parent = selectSnapshot(current.metadata);
    const updated = await current.updateWhere(
      eq(3),
      { value: 300n },
      { columnFiles: true },
    );
    const snapshot = selectSnapshot(updated.metadata);
    const [after] = await updated.planFiles();
    assert.equal(after.file.path, before.file.path);
    assert.equal(after.file.recordCount, 3n);
    assert.equal(after.fileSequenceNumber, before.fileSequenceNumber);
    assert.equal(after.dataSequenceNumber, snapshot['sequence-number']);
    assert.equal(after.file.deletionVector.cardinality, 1n);
    assert.deepEqual(
      after.file.columnFiles.map((column) => column.fieldIds),
      [[2, lineageSequenceId, lineageTimestampId]],
    );
    assert.deepEqual(await Array.fromAsync(updated.scan({ lineage: true })), [
      {
        ...initial[0],
        _row_id: 0n,
        _last_updated_sequence_number: origin['sequence-number'],
        _last_updated_timestamp: timestamp(origin),
      },
      {
        ...initial[2],
        value: 300n,
        _row_id: 2n,
        _last_updated_sequence_number: snapshot['sequence-number'],
        _last_updated_timestamp: timestamp(snapshot),
      },
    ]);
    assert.deepEqual(
      await Array.fromAsync(
        updated.scan({ where: { op: 'gt', column: 'value', value: 100n } }),
      ),
      [{ ...initial[2], value: 300n }],
    );
    assert.deepEqual(
      await Array.fromAsync(
        updated.scan({ snapshotId: parent['snapshot-id'] }),
      ),
      [initial[0], initial[2]],
    );
    const changes = await Array.fromAsync(
      updated.scanChanges({
        fromSnapshotExclusive: parent['snapshot-id'],
        computeUpdates: true,
        identifierColumns: ['id'],
      }),
    );
    assert.deepEqual(
      changes.map(({ type, row }) => [type, row]),
      [
        ['UPDATE_BEFORE', initial[2]],
        ['UPDATE_AFTER', { ...initial[2], value: 300n }],
      ],
    );

    const updatedAgain = await updated.updateWhere(
      eq(1),
      { label: 'first' },
      { columnFiles: true },
    );
    const reopened = await LocalTable.open(dir);
    const [next] = await reopened.planFiles();
    assert.deepEqual(
      next.file.columnFiles.map((column) => column.fieldIds),
      [[2], [3, lineageSequenceId, lineageTimestampId]],
    );
    assert.deepEqual(await Array.fromAsync(reopened.scan({ lineage: true })), [
      {
        ...initial[0],
        label: 'first',
        _row_id: 0n,
        _last_updated_sequence_number: selectSnapshot(updatedAgain.metadata)[
          'sequence-number'
        ],
        _last_updated_timestamp: timestamp(
          selectSnapshot(updatedAgain.metadata),
        ),
      },
      {
        ...initial[2],
        value: 300n,
        _row_id: 2n,
        _last_updated_sequence_number: snapshot['sequence-number'],
        _last_updated_timestamp: timestamp(snapshot),
      },
    ]);
  },
);

for (const race of ['update', 'delete', 'matching append', 'other append']) {
  test('column update handles concurrent ' + race, async (t) => {
    const { dir, table } = await create(t, {
      properties: { 'commit.retry.min-wait-ms': '0' },
    });
    const base = await table.append(initial);
    const [task] = await base.planFiles();
    let attempts = 0;
    let winner;
    const pending = base.updateWhere(eq(1), { value: 100n }, {
      columnFiles: true,
      async onProgress(event) {
        if (event.phase !== 'commit' || ++attempts !== 1) {
          return;
        }
        if (race === 'update') {
          winner = await base.updateWhere(eq(2), { value: 200n }, {
            columnFiles: true,
          });
        } else if (race === 'delete') {
          winner = await base.deletePositions([
            { path: task.file.path, position: 1n },
          ]);
        } else {
          const id = race === 'matching append' ? 1 : 4;
          winner = await base.append([{ id, value: 40n, label: 'new' }]);
        }
      },
    });
    if (race === 'other append') {
      const updated = await pending;
      assert.equal(attempts, 2);
      const rows = await Array.fromAsync(updated.scan());
      assert.deepEqual(rows.sort((a, b) => a.id - b.id), [
        { ...initial[0], value: 100n }, initial[1], initial[2],
        { id: 4, value: 40n, label: 'new' },
      ]);
    } else {
      await assert.rejects(pending, { icebergCode: 'COMMIT_CONFLICT' });
      assert.equal(attempts, 1);
      const current = await LocalTable.open(dir);
      assert.equal(current.metadataLocation, winner.metadataLocation);
      assert.deepEqual(
        await Array.fromAsync(current.scan()),
        await Array.fromAsync(winner.scan()),
      );
    }
  });
}

test('fixed column patches skip unrelated Parquet data', async (t) => {
  const { table } = await create(t, {
    properties: {
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    },
  });
  const label = 'x'.repeat(200_000);
  const base = await table.append([{ ...initial[0], label }, initial[1]]);
  const [{ file }] = await base.planFiles();
  let bytes = 0;
  const io = { ...localFileIO };
  for (const method of ['read', 'readRange']) {
    io[method] = async (path, ...args) => {
      const data = await localFileIO[method](path, ...args);
      if (path === file.path) {
        bytes += data.byteLength;
      }
      return data;
    };
  }
  const planned = await prepareUpdate(
    io, base.metadata, base.metadata.location, eq(1), { value: 99n },
    { columnFiles: true },
  );
  assert.equal(planned.columnUpdates.size, 1);
  assert.ok(bytes > 0 && bytes < label.length, `read ${bytes} bytes`);
  const updated = await base.updateWhere(eq(1), (row) => {
    assert.deepEqual(row, { ...initial[0], label });
    return { value: BigInt(row.label.length) };
  }, { columnFiles: true });
  assert.deepEqual(await Array.fromAsync(updated.scan()), [
    { ...initial[0], value: BigInt(label.length), label }, initial[1],
  ]);
});

test('column updates validate the original schema before invoking a patch',
  async (t) => {
    const { table } = await create(t);
    const base = await table.append(initial);
    const expectedSchema = structuredClone(schema);
    expectedSchema.fields[1].name = 'renamed';
    const pending = base.updateWhere(eq(1), () => {
      assert.fail('stale schema reached the patch callback');
    }, { columnFiles: true, expectedSchema });
    expectedSchema.fields[1].name = 'value';
    await assert.rejects(pending, { icebergCode: 'SCHEMA_MISMATCH' });
  });

test(
  'a v4 column update bakes inherited equality deletes into its replacement data age',
  async (t) => {
    const { table } = await create(t, { formatVersion: 3 });
    const rows = await table.append(initial);
    const deleted = await rows.deleteEqual(['id'], [{ id: 2 }]);
    const upgraded = await deleted.upgrade(4);
    const updated = await upgraded.updateWhere(
      eq(1),
      { value: 99n },
      { columnFiles: true },
    );
    const [task] = await updated.planFiles();
    assert.equal(task.file.deletionVector.cardinality, 1n);
    assert.deepEqual(await Array.fromAsync(updated.scan()), [
      { ...initial[0], value: 99n },
      initial[2],
    ]);
  },
);

test(
  'partition source updates fall back or reject without repeating a callback',
  async (t) => {
    const { dir, table } = await create(t, {
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'field-id': 1000,
            name: 'id_partition',
            'source-id': 1,
            transform: 'identity',
          },
        ],
      },
    });
    const start = await table.append(initial);
    assert.equal(
      await start.updateWhere(eq(1), { id: 1 }, { columnFiles: true }),
      start,
    );
    const previous = (await readdir(dir, { recursive: true })).sort();
    let patches = 0;
    await assert.rejects(
      start.updateWhere(
        eq(1),
        (row) => {
          patches++;
          return { id: row.id + 7 };
        },
        { columnFiles: true },
      ),
      /changes partition or sort source id/,
    );
    assert.equal(patches, 1);
    assert.deepEqual(
      (await readdir(dir, { recursive: true })).sort(),
      previous,
    );
    const moved = await start.updateWhere(
      eq(1),
      { id: 8 },
      { columnFiles: true },
    );
    const tasks = await moved.planFiles();
    assert.ok(tasks.some((task) => task.file.partition.id_partition === 8));
    assert.ok(tasks.every((task) => task.file.columnFiles === undefined));
  },
);

test(
  'preserves no-op sequences and replaces or clears stale expression statistics',
  async (t) => {
    const { table } = await create(t, {
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'field-id': 1000,
            name: 'id_group',
            'source-id': 1,
            transform: 'truncate[10]',
          },
        ],
      },
      statsFields: [
        { type: 'partition-value', 'partition-field-id': 1000 },
        {
          type: 'expr-value',
          'data-type': 'long',
          expr: {
            type: 'apply',
            function: 'twice',
            arguments: [{ type: 'reference', id: 2 }],
          },
        },
      ],
    });
    const statsFunctions = (name) =>
      name === 'twice'
        ? { deterministic: true, type: 'long', evaluate: (x) => x * 2n }
        : undefined;
    const start = await table.append(initial, { statsFunctions });
    const [partitionId, expressionId] = start.metadata['stats-fields'].map(
      (field) => field['field-id'],
    );
    const [before] = await start.planFiles();
    assert.ok(before.file.lowerBounds.has(partitionId));
    assert.ok(before.file.lowerBounds.has(expressionId));
    assert.equal(
      await start.updateWhere(eq(1), { value: 10 }, { columnFiles: true }),
      start,
    );
    const mixed = await start.updateWhere(
      { op: 'lt', column: 'id', value: 3 },
      (row) => ({ value: row.id === 1 ? 10 : 90n }),
      { columnFiles: true },
    );
    const [updated] = await mixed.planFiles();
    assert.ok(updated.file.lowerBounds.has(partitionId));
    assert.ok(!updated.file.lowerBounds.has(expressionId));
    const actual = await Array.fromAsync(mixed.scan({ lineage: true }));
    assert.equal(
      actual[0]._last_updated_sequence_number,
      selectSnapshot(start.metadata)['sequence-number'],
    );
    assert.equal(
      actual[1]._last_updated_sequence_number,
      selectSnapshot(mixed.metadata)['sequence-number'],
    );
    const recomputed = await mixed.updateWhere(
      eq(1),
      { value: 40n },
      { columnFiles: true, statsFunctions },
    );
    const [last] = await recomputed.planFiles();
    assert.equal(
      Buffer.from(last.file.lowerBounds.get(expressionId)).readBigInt64LE(),
      60n,
    );
    assert.equal(
      Buffer.from(last.file.upperBounds.get(expressionId)).readBigInt64LE(),
      180n,
    );
  },
);

for (const format of ['parquet', 'avro', 'orc']) {
  test(`encrypted ${format} column files retain deletions and lineage`, async (
    t) => {
    const { table } = await create(t, {
      properties: { 'encryption.key-id': fixtureMasterKeyId },
    });
    const start = await table.append(initial, { encryption });
    const [base] = await start.planFiles({ encryption });
    const deleted = await start.deletePositions(
      [{ path: base.file.path, position: 1n }],
      { encryption },
    );
    const updated = await deleted.updateWhere(
      eq(3),
      { value: 99n },
      { columnFiles: true, format, encryption },
    );
    const [current] = await updated.planFiles({ encryption });
    assert.equal(current.file.path, base.file.path);
    assert.equal(current.file.columnFiles[0].fileFormat, format.toUpperCase());
    assert.ok(current.file.columnFiles[0].keyMetadata?.byteLength);
    assert.ok(current.file.deletionVector.keyMetadata?.byteLength);
    assert.deepEqual(
      await Array.fromAsync(updated.scan({ encryption, lineage: true })),
      [
        {
          ...initial[0],
          _row_id: 0n,
          _last_updated_sequence_number: selectSnapshot(start.metadata)[
            'sequence-number'
          ],
          _last_updated_timestamp: timestamp(selectSnapshot(start.metadata)),
        },
        {
          ...initial[2],
          value: 99n,
          _row_id: 2n,
          _last_updated_sequence_number: selectSnapshot(updated.metadata)[
            'sequence-number'
          ],
          _last_updated_timestamp: timestamp(selectSnapshot(updated.metadata)),
        },
      ],
    );
  });
}

test(
  'enforces v4 constraints on changed overlay rows before publication',
  async (t) => {
    const { dir, table } = await create(t, {
      constraints: [
        {
          type: 'check',
          name: 'positive_value',
          enforced: true,
          expression: {
            type: 'gt',
            left: { type: 'reference', id: 2 },
            right: { type: 'literal', 'data-type': 'long', value: 0n },
          },
        },
      ],
    });
    const original = await table.append(initial);
    const files = (await readdir(dir, { recursive: true })).sort();
    await assert.rejects(
      original.updateWhere(eq(2), { value: -1n }, { columnFiles: true }),
      /Constraint positive_value would be violated/,
    );
    assert.equal(
      (await original.refresh()).metadataLocation,
      original.metadataLocation,
    );
    assert.deepEqual((await readdir(dir, { recursive: true })).sort(), files);
    const updated = await original.updateWhere(
      eq(2),
      { value: 25n },
      { columnFiles: true },
    );
    assert.deepEqual(selectSnapshot(updated.metadata)['constraint-statuses'], {
      valid: [1],
    });
    assert.deepEqual(await Array.fromAsync(updated.scan()), [
      initial[0],
      { ...initial[1], value: 25n },
      initial[2],
    ]);
  },
);
