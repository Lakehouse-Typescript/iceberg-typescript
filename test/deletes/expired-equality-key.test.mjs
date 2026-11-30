import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable, stringifyIcebergJson } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { encodeParquet } from 'iceberg-typescript/parquet';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const field = (id, name, type, required = true) => ({
  id,
  name,
  type,
  required,
});
const id = field(1, 'id', 'int');
const schema = (fields) => ({
  type: 'struct',
  'schema-id': 0,
  fields: [id, ...fields],
});
const info = (fields) => field(2, 'info', { type: 'struct', fields }, false);
const orderById = (a, b) => a.id - b.id;

async function prune(table, encryption, retainLast = 1) {
  table = await table.expireSnapshots({
    olderThan: Number.MAX_SAFE_INTEGER,
    retainLast,
    encryption,
  });
  const metadata = structuredClone(table.metadata);
  assert.equal(metadata.snapshots.length, retainLast);
  metadata.schemas = metadata.schemas.filter(
    (schema) => schema['schema-id'] === metadata['current-schema-id'],
  );
  await writeFile(
    new URL(table.metadataLocation),
    stringifyIcebergJson(metadata),
  );
  return LocalTable.open(table.directory);
}

for (const formatVersion of [2, 3]) {
  test(`v${formatVersion
    } reads a dropped equality key after its schema expires`, async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-expired-equality-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const note = field(4, 'note', 'string');
    const definition = schema([info([field(3, 'code', 'string'), note])]);
    for (const format of ['avro', 'parquet']) {
      const directory = join(root, format);
      const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
      const properties = encryption
        ? { 'encryption.key-id': fixtureMasterKeyId }
        : undefined;
      const write = { format, encryption };
      let table = await LocalTable.create(directory, definition, {
        formatVersion,
        properties,
      });
      table = await table.append(
        [
          { id: 1, info: { code: 'drop', note: 'old' } },
          { id: 2, info: { code: 'keep', note: 'old' } },
        ],
        write,
      );
      table = await table.deleteEqual(
        ['info.code'],
        [{ info: { code: 'drop' } }],
        write,
      );
      table = await table.updateSchema(schema([info([note])]));
      table = await table.updateSchema(
        schema([info([note, field(5, 'code', 'string', false)])]),
      );
      table = await table.append(
        [{ id: 3, info: { code: 'drop', note: 'new' } }],
        write,
      );
      table = await prune(table, encryption);
      assert.deepEqual(
        (await Array.fromAsync(table.scan({ encryption }))).sort(orderById),
        [
          { id: 2, info: { note: 'old', code: null } },
          { id: 3, info: { note: 'new', code: 'drop' } },
        ],
      );
      assert.equal(await table.countRows({ encryption }), 2n);
      const columns = { columns: ['id'], encryption, batchSize: 1 };
      assert.deepEqual(
        (await Array.fromAsync(table.scanRowBatches(columns)))
          .flat()
          .sort(orderById),
        [{ id: 2 }, { id: 3 }],
      );
      const batches = await Array.fromAsync(table.scanColumns(columns));
      assert.deepEqual(
        batches.flatMap((batch) => batch.columns.id).sort(),
        [2, 3],
      );
      const arrow = await Array.fromAsync(scanArrow(table, columns));
      assert.deepEqual(
        arrow.flatMap((batch) => [...batch.getChild('id')]).sort(),
        [2, 3],
      );
    }
  });
}

test(
  'recovers the initial default of an expired equality field from manifest schemas',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-equality-archived-default-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const key = {
      ...field(2, 'code', 'string', false),
      'initial-default': 'remove',
      'write-default': 'other',
    };
    let table = await LocalTable.create(root, schema([]), { formatVersion: 3 });
    table = await table.append([{ id: 1 }]);
    const [old] = await table.planFiles();
    table = await table.updateSchema(schema([key]));
    table = await table.append([{ id: 2, code: 'keep' }], { format: 'avro' });
    const updated = (await table.planFiles()).find(
      (task) => task.file.path !== old.file.path,
    );
    table = await table.deleteEqual(['code'], [{ code: 'remove' }], {
      format: 'avro',
    });
    table = await table.updateSchema(schema([]));
    table = await table.append([{ id: 3 }]);
    table = await prune(table);
    assert.deepEqual((await Array.fromAsync(table.scan())).sort(orderById), [
      { id: 2 },
      { id: 3 },
    ]);
    const tasks = await table.planFiles();
    const opened = await IcebergTable.fromMetadata(
      table.metadataLocation,
      localFileIO,
    );
    await assert.rejects(
      Array.fromAsync(opened.scan({}, tasks)),
      /Cannot recover initial default for dropped equality field ID 2/,
    );
    const parent = table.metadata['current-snapshot-id'];
    table = await table.removeFiles([old.file.path, updated.file.path]);
    table = await prune(table, undefined, 2);
    assert.deepEqual(
      await Array.fromAsync(
        table.scanChanges({ fromSnapshotExclusive: parent }),
      ),
      [
        {
          type: 'DELETE',
          snapshotId: table.metadata['current-snapshot-id'],
          ordinal: 0,
          row: { id: 2 },
        },
      ],
    );
  },
);

test(
  'uses historical equality defaults in table operations that reuse the snapshot plan',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-equality-operations-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const note = field(2, 'note', 'string', false);
    const key = {
      ...field(3, 'code', 'string', false),
      'initial-default': 'remove',
      'write-default': 'other',
    };
    let table = await LocalTable.create(root, schema([note]), {
      formatVersion: 3,
    });
    table = await table.append([{ id: 1 }, { id: 2 }, { id: 3 }]);
    table = await table.updateSchema(schema([key, note]));
    table = await table.deleteEqual(
      ['id', 'code'],
      [{ id: 1, code: 'remove' }],
      {
        format: 'avro',
      },
    );
    table = await table.updateSchema(schema([note]));
    table = await table.append([{ id: 4 }]);
    table = await prune(table);

    const [partition] = await table.computePartitionStatistics({ exact: true });
    assert.equal(partition.total_record_count, 3n);
    assert.deepEqual(await table.aggregate([{ op: 'min', column: 'id' }]), [2]);

    const where = { op: 'eq', column: 'id', value: 2 };
    const operations = [
      [
        'delete',
        (table, branch) => table.deleteWhere(where, { branch }),
        [
          [3, null],
          [4, null],
        ],
      ],
      [
        'patch',
        (table, branch) =>
          table.updateWhere(where, { note: 'change' }, { branch }),
        [
          [2, 'change'],
          [3, null],
          [4, null],
        ],
      ],
      [
        'callback',
        (table, branch) =>
          table.updateWhere(where, () => ({ note: 'change' }), { branch }),
        [
          [2, 'change'],
          [3, null],
          [4, null],
        ],
      ],
      [
        'merge',
        (table, branch) =>
          table.mergeInto([{ id: 2, note: 'change' }], {
            keys: ['id'],
            branch,
          }),
        [
          [2, 'change'],
          [3, null],
          [4, null],
        ],
      ],
      [
        'compact',
        (table, branch) =>
          table.compact({ selection: { rewriteAll: true }, branch }),
        [
          [2, null],
          [3, null],
          [4, null],
        ],
      ],
    ];
    const parent = table.metadata['current-snapshot-id'];
    const before = (await Array.fromAsync(table.scan({ lineage: true }))).sort(
      orderById,
    );
    for (const [branch, mutate, expected] of operations) {
      table = await table.setRef(branch, parent, 'branch');
      table = await mutate(table, branch);
      const after = (
        await Array.fromAsync(table.scan({ lineage: true, ref: branch }))
      ).sort(orderById);
      assert.deepEqual(
        after.map((row) => [row.id, row.note]),
        expected,
        branch,
      );
      for (const row of after) {
        const previous = before.find((value) => value.id === row.id);
        assert.equal(row._row_id, previous._row_id, branch);
        if (row.note === previous.note) {
          assert.equal(
            row._last_updated_sequence_number,
            previous._last_updated_sequence_number,
            branch,
          );
        } else {
          assert.equal(
            row._last_updated_sequence_number,
            table.metadata['last-sequence-number'],
            branch,
          );
        }
      }
    }
    assert.deepEqual(
      (await Array.fromAsync(table.scan({ lineage: true }))).sort(orderById),
      before,
    );
  },
);

test(
  'reads a widened equality key when only its older schema is kept by a tag',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-retained-equality-key-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const key = field(2, 'key', 'int');
    let table = await LocalTable.create(root, schema([key]), {
      formatVersion: 2,
    });
    table = await table.append([{ id: 1, key: 7 }], { format: 'avro' });
    table = await table.setRef(
      'narrow',
      table.metadata['current-snapshot-id'],
      'tag',
    );
    table = await table.updateSchema(schema([{ ...key, type: 'long' }]));
    table = await table.append([
      { id: 2, key: 3_000_000_000n },
      { id: 3, key: 8n },
    ]);
    table = await table.deleteEqual(
      ['key'],
      [{ key: 7n }, { key: 3_000_000_000n }],
      { format: 'avro' },
    );
    table = await table.updateSchema(schema([]));
    table = await table.append([{ id: 4 }]);
    table = await table.expireSnapshots({
      olderThan: Number.MAX_SAFE_INTEGER,
      retainLast: 1,
    });
    const metadata = structuredClone(table.metadata);
    metadata.schemas = metadata.schemas.filter(
      (schema) => schema['schema-id'] !== 1,
    );
    assert.equal(metadata.schemas.length, 2);
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    const reopened = await LocalTable.open(root);
    assert.deepEqual((await Array.fromAsync(reopened.scan())).sort(orderById), [
      { id: 3 },
      { id: 4 },
    ]);
    assert.deepEqual(await Array.fromAsync(reopened.scan({ ref: 'narrow' })), [
      { id: 1, key: 7 },
    ]);
  },
);

test(
  'uses a stored UUID annotation for an expired key with a legacy Parquet delete file',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-expired-uuid-key-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const key = field(2, 'key', 'uuid');
    const removed = '01234567-89ab-cdef-0123-456789abcdef';
    let table = await LocalTable.create(root, schema([key]), {
      formatVersion: 2,
    });
    table = await table.append([
      { id: 1, key: removed },
      { id: 2, key: '00000000-0000-0000-0000-000000000000' },
    ]);
    table = await table.deleteEqual(['key'], [{ key: removed }]);
    table = await table.updateSchema(schema([]));
    table = await table.append([{ id: 3 }]);
    table = await prune(table);
    const tasks = await table.planFiles();
    const target = tasks.find((task) => task.deletes.length);
    const [deletion] = target.deletes;
    const bytes = encodeParquet(
      { ...schema([]), fields: [{ ...key, type: 'fixed[16]' }] },
      [{ key: Buffer.from(removed.replaceAll('-', ''), 'hex') }],
    );
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      read: (path) =>
        path === deletion.file.path
          ? Promise.resolve(bytes)
          : localFileIO.read(path),
    });
    const altered = {
      ...target,
      deletes: [
        {
          ...deletion,
          file: { ...deletion.file, fileSize: BigInt(bytes.length) },
        },
      ],
    };
    assert.deepEqual(await Array.fromAsync(opened.scan({}, [altered])), [
      { id: 2 },
    ]);
  },
);
