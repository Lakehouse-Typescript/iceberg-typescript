import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { encodeAvro } from '../../dist/avro/container/index.js';

const id = { id: 1, name: 'id', type: 'int', required: true };
const key = { id: 2, name: 'key', type: 'int', required: false };
const detail = {
  id: 3,
  name: 'detail',
  type: { type: 'struct', fields: [key] },
  required: false,
};
const schema = (fields) => ({ type: 'struct', 'schema-id': 0, fields });

test('v2 equality deletes require explicit keys and accept null values',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-explicit-delete-key-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    for (const { field, column, missing, nullKeys, present } of [
      {
        field: key,
        column: 'key',
        missing: [{}, { key: undefined }],
        nullKeys: [{ key: null }],
        present: { key: 7 },
      },
      {
        field: detail,
        column: ['detail', 'key'],
        missing: [{}, { detail: {} }, { detail: { key: undefined } }],
        nullKeys: [{ detail: null }, { detail: { key: null } }],
        present: { detail: { key: 7 } },
      },
    ]) {
      const empty = await LocalTable.create(
        join(root, field.name), schema([id, field]), { formatVersion: 2 },
      );
      const survivor = { id: 3, ...present };
      const table = await empty.append([
        ...nullKeys.map((values, index) => ({ id: index + 1, ...values })),
        survivor,
      ]);
      for (const row of missing) {
        await assert.rejects(table.deleteEqual([column], [row]), {
          icebergCode: 'INVALID_ARGUMENT', message: /Missing equality key/,
        });
      }
      assert.equal(
        (await table.refresh()).metadataLocation, table.metadataLocation,
      );
      const deleted = await table.deleteEqual([column], [nullKeys[0]]);
      assert.deepEqual(await Array.fromAsync(deleted.scan()), [survivor]);
    }
  },
);

async function readWithReplacement(table, bytes) {
  const [task] = await table.planFiles();
  const [deletion] = task.deletes;
  const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
    read: (path) =>
      path === deletion.file.path
        ? Promise.resolve(bytes)
        : localFileIO.read(path),
  });
  const altered = {
    ...task,
    deletes: [
      {
        ...deletion,
        file: { ...deletion.file, fileSize: BigInt(bytes.length) },
      },
    ],
  };
  return Array.fromAsync(opened.scan({}, [altered]));
}

for (const [format, encode] of [
  ['avro', encodeRows],
  ['parquet', encodeParquet],
]) {
  test(`requires the stored equality field path in ${format} delete files`,
    async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-equality-key-schema-'));
    t.after(() => rm(root, { recursive: true, force: true }));

    const scalar = await LocalTable.create(
      join(root, 'scalar'),
      schema([id, key]),
      { formatVersion: 2 },
    );
    const rows = [
      { id: 1, key: null },
      { id: 2, key: 7 },
    ];
    const data = await scalar.append(rows);
    const table = await data.deleteEqual(['key'], [{ key: 7 }], { format });
    assert.deepEqual(await Array.fromAsync(table.scan()), [rows[0]]);
    const missing = encode(schema([id]), [{ id: 7 }]);
    await assert.rejects(
      readWithReplacement(table, missing),
      /Missing equality field ID 2 in delete file/,
    );

    const nested = await LocalTable.create(
      join(root, 'nested'),
      schema([id, detail]),
      { formatVersion: 2 },
    );
    const details = [
      { id: 1, detail: null },
      { id: 2, detail: { key: 7 } },
    ];
    const nestedData = await nested.append(details);
    const nestedTable = await nestedData.deleteEqual(
      [['detail', 'key']],
      [{ detail: { key: 7 } }],
      { format },
    );
    assert.deepEqual(await Array.fromAsync(nestedTable.scan()), [details[0]]);
    const wrongParent = encode(schema([key]), [{ key: 7 }]);
    await assert.rejects(
      readWithReplacement(nestedTable, wrongParent),
      /Missing equality field ID 2 in delete file/,
    );
  });
}

test(
  'accepts an Avro equality key matched by a configured name mapping',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-mapped-equality-key-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const initial = await LocalTable.create(root, schema([id, key]), {
      formatVersion: 2,
      properties: {
        'schema.name-mapping.default': JSON.stringify([
          { 'field-id': 2, names: ['old_key'] },
        ]),
      },
    });
    const data = await initial.append([
      { id: 1, key: null },
      { id: 2, key: 7 },
    ]);
    const table = await data.deleteEqual(['key'], [{ key: 7 }], {
      format: 'avro',
    });
    const aliased = encodeAvro(
      {
        type: 'record',
        name: 'older_keys',
        fields: [{ name: 'old_key', type: 'int' }],
      },
      [{ old_key: 7 }],
    );
    assert.deepEqual(await readWithReplacement(table, aliased), [
      { id: 1, key: null },
    ]);
  },
);

test('writes the equality key used to route a partition-scoped delete', async (
  t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-scoped-equality-key-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const partitionSpec = {
    'spec-id': 0,
    fields: [
      { 'source-id': 2, 'field-id': 1000, name: 'key', transform: 'identity' },
    ],
  };
  for (const [formatVersion, format] of [
    [2, 'parquet'],
    [3, 'avro'],
  ]) {
    const initial = await LocalTable.create(
      join(root, String(formatVersion)),
      schema([id, detail]),
      {
        formatVersion,
        partitionSpec,
      },
    );
    const rows = [
      { id: 1, detail: { key: 7 } },
      { id: 2, detail: { key: 9 } },
    ];
    const data = await initial.append(rows);
    let reads = 0;
    const deletion = {
      detail: {
        get key() {
          return ++reads <= 2 ? 7 : 9;
        },
      },
      get ignored() {
        throw new Error('Unexpected field read');
      },
    };
    const table = await data.deleteEqual([['detail', 'key']], [deletion], {
      partitionSpec: 'current',
      format,
    });
    assert.equal(reads, 1);
    const [file] = await Array.fromAsync(table.scanMetadata('delete_files'));
    assert.deepEqual(file.partition, { key: 7 });
    assert.deepEqual(await Array.fromAsync(table.scan()), [rows[1]]);
    assert.equal(await table.countRows(), 1n);
  }
});

test(
  'copies mutable equality values when first read by the partition transform',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-binary-equality-key-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const binaryKey = { ...key, type: 'binary' };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'key',
          transform: 'identity',
        },
      ],
    };
    const initial = await LocalTable.create(root, schema([id, binaryKey]), {
      formatVersion: 3,
      partitionSpec,
    });
    const bytes = Uint8Array.of(7);
    const data = await initial.append([
      { id: 1, key: bytes },
      { id: 2, key: Uint8Array.of(9) },
    ]);
    const table = await data.deleteEqual(
      ['id', 'key'],
      [
        {
          get id() {
            bytes[0] = 9;
            return 1;
          },
          key: bytes,
        },
      ],
      { partitionSpec: 'current' },
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).map((row) => row.id),
      [2],
    );
  },
);
