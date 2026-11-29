import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { readManifestList } from '../../dist/entrypoints/manifests.js';
import {
  avroNode,
  compile,
  decodeAvro,
  decodeAvroFile,
  decodeRows,
  encodeAvro,
} from '../../dist/avro/index.js';
import { schema } from './range-fixture.mjs';

test('v2 Avro imports reject a mapped column hidden by partial IDs', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-avro-partial-ids-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const table = await LocalTable.create(join(root, 'table'), {
    ...schema,
    fields: [schema.fields[0], { ...schema.fields[1], required: false }],
  }, {
    formatVersion: 2,
    properties: {
      'schema.name-mapping.default': JSON.stringify([
        { 'field-id': 1, names: ['id'] },
        { 'field-id': 2, names: ['stored_value'] },
      ]),
    },
  });
  async function descriptor(name, tags) {
    const path = join(root, `${name}.avro`);
    const bytes = encodeAvro({ type: 'record', name: 'row', fields: [
      { name: 'id', type: 'long', ...tags[0] },
      { name: 'stored_value', type: ['null', 'string'], ...tags[1] },
    ] }, [{ id: 1n, stored_value: 'kept' }]);
    await writeFile(path, bytes);
    return { path, format: 'AVRO', partition: {}, recordCount: 1n,
      fileSize: BigInt(bytes.length) };
  }
  const partial = await descriptor('partial', [{ 'field-id': 1 }]);
  for (const trustFileMetadata of [false, true]) {
    await assert.rejects(table.appendFiles([partial], { trustFileMetadata }), {
      icebergCode: 'INVALID_ARGUMENT', message: /field ID for value.*partial/,
    });
  }
  assert.deepEqual((await table.refresh()).metadata.snapshots, []);
  const legacy = await descriptor('legacy', []);
  const complete = await descriptor('complete', [
    { 'field-id': 1 }, { 'field-id': 2 },
  ]);
  const updated = await table.appendFiles([legacy, complete]);
  const row = { id: 1n, value: 'kept' };
  assert.deepEqual(await Array.fromAsync(updated.scan()), [row, row]);
});

test('v2 Avro imports validate mapped fields inside list elements', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-avro-partial-list-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const items = { id: 2, name: 'items', required: false, type: {
    type: 'list', 'element-id': 3, 'element-required': true,
    element: { type: 'struct', fields: [
      { id: 4, name: 'label', type: 'string', required: false },
    ] },
  } };
  const table = await LocalTable.create(join(root, 'table'), {
    ...schema, fields: [schema.fields[0], items],
  }, {
    formatVersion: 2,
    properties: {
      'schema.name-mapping.default': JSON.stringify([
        { 'field-id': 1, names: ['id'] },
        { 'field-id': 2, names: ['items'], fields: [
          { 'field-id': 3, names: ['element'], fields: [
            { 'field-id': 4, names: ['stored_label'] },
          ] },
        ] },
      ]),
    },
  });
  const path = join(root, 'nested.avro');
  const bytes = encodeAvro({ type: 'record', name: 'row', fields: [
    { 'field-id': 1, name: 'id', type: 'long' },
    { 'field-id': 2, name: 'items', type: {
      type: 'array', 'element-id': 3,
      items: { type: 'record', name: 'item', fields: [
        { name: 'stored_label', type: ['null', 'string'] },
      ] },
    } },
  ] }, [{ id: 1n, items: [{ stored_label: 'kept' }] }]);
  await writeFile(path, bytes);
  await assert.rejects(table.describeDataFile(path), {
    icebergCode: 'INVALID_ARGUMENT',
    message: /field ID for items\.element\.label/,
  });
});

for (const hasIds of [true, false]) {
  test(`discovers optional Avro struct paths from ${hasIds ? 'field IDs'
    : 'name mapping'}`, async () => {
    const fieldId = (id) => (hasIds ? { 'field-id': id } : {});
    const writer = {
      type: 'record',
      name: 'keys',
      fields: [
        {
          name: 'detail_data',
          'iceberg-field-name': 'detail.data',
          ...fieldId(2),
          type: [
            'null',
            {
              type: 'record',
              name: 'detail',
              fields: [
                {
                  name: 'stored_time',
                  ...fieldId(3),
                  type: {
                    type: 'long',
                    logicalType: 'timestamp-nanos',
                    'adjust-to-utc': true,
                  },
                  default: 15,
                },
              ],
            },
          ],
          default: null,
        },
        {
          name: 'items',
          ...fieldId(4),
          type: {
            type: 'array',
            ...(hasIds && { 'element-id': 5 }),
            items: {
              type: 'record',
              name: 'item',
              fields: [{ name: 'nested', ...fieldId(6), type: 'int' }],
            },
          },
        },
      ],
    };
    const nameMapping = [
      {
        names: ['detail.data'],
        'field-id': 2,
        fields: [{ names: ['stored_time'], 'field-id': 3 }],
      },
      {
        names: ['items'],
        'field-id': 4,
        fields: [
          {
            names: ['element'],
            'field-id': 5,
            fields: [{ names: ['nested'], 'field-id': 6 }],
          },
        ],
      },
    ];
    const leaf = {
      id: 3,
      name: 'stored_time',
      type: 'timestamptz_ns',
      required: true,
    };
    const parent = {
      id: 2,
      name: 'detail.data',
      type: { type: 'struct', fields: [leaf] },
      required: false,
    };
    const target = { ...schema, fields: [parent] };
    const options = {
      nameMapping,
      resolveSchema(typeOf, fieldPath) {
        assert.equal(typeOf([2, 3]), hasIds ? 'timestamptz_ns' : undefined);
        assert.deepEqual(fieldPath(3), [parent, leaf]);
        assert.equal(fieldPath(2), undefined);
        assert.equal(fieldPath(6), undefined);
        assert.equal(fieldPath(100), undefined);
        return target;
      },
    };
    const rows = [
      { detail_data: null, items: [] },
      { detail_data: { stored_time: -2n }, items: [{ nested: 8 }] },
    ];
    const bytes = encodeAvro(writer, rows);
    const expected = [
      { 'detail.data': null },
      { 'detail.data': { stored_time: -2n } },
    ];
    assert.deepEqual(
      [...decodeRows(decodeAvro(bytes), target, options)],
      expected,
    );
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    assert.deepEqual(
      await Array.fromAsync(decodeAvroFile(source, target, options)),
      expected,
    );
  });
}

test(
  'preserves every native Avro string map key through data file projection',
  async () => {
    const writer = {
      type: 'record',
      name: 'rows',
      fields: [
        { name: 'skip', type: 'int', 'field-id': 1 },
        {
          name: 'stored',
          'field-id': 2,
          type: { type: 'map', 'key-id': 3, 'value-id': 4, values: 'int' },
        },
      ],
    };
    const declared = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        {
          id: 2,
          name: 'selected',
          required: true,
          type: {
            type: 'map',
            'key-id': 3,
            key: 'string',
            'value-id': 4,
            value: 'long',
            'value-required': true,
          },
        },
      ],
    };
    const data = [
      ['__proto__', 5],
      ['constructor', 2],
      ['toString', -3],
    ];
    const bytes = encodeAvro(writer, [
      { skip: 1, stored: Object.fromEntries(data) },
    ]);
    const expected = [
      { selected: new Map(data.map(([key, value]) => [key, BigInt(value)])) },
    ];
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    assert.deepEqual([...decodeRows(decodeAvro(bytes), declared)], expected);
    assert.deepEqual(
      await Array.fromAsync(decodeAvroFile(source, declared)),
      expected,
    );

    const map = compile({ type: 'map', values: 'int' });
    const row = Object.fromEntries(data);
    const encoded = map.toBuffer(row);
    const long = compile('long');
    const count = BigInt(data.length);
    const entries = encoded.subarray(long.toBuffer(count).length, -1);
    const rangedBlock = Buffer.concat([
      long.toBuffer(-count),
      long.toBuffer(BigInt(entries.length)),
      entries,
      Buffer.of(0),
    ]);
    assert.deepEqual(map.fromBuffer(rangedBlock), row);
  },
);

test(
  'writes and reopens Avro records with colliding escaped names and intact field IDs',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-avro-field-names-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const names = ['a-b', 'a_x2Db', 'a_x2Db_1'];
    const fields = (start, defaults) =>
      names.map((name, index) => ({
        id: start + index,
        name,
        type: 'int',
        required: true,
        ...(defaults !== undefined && {
          'initial-default': defaults + index,
          'write-default': defaults + index,
        }),
      }));
    const definition = {
      ...schema,
      fields: [
        ...fields(1),
        {
          id: 4,
          name: 'details',
          required: true,
          type: { type: 'struct', fields: fields(5, 30) },
          'initial-default': {},
          'write-default': {},
        },
      ],
    };
    const values = (start) =>
      Object.fromEntries(names.map((name, index) => [name, start + index]));
    const row = { ...values(10), details: values(20) };
    const omitted = values(40);
    const original = await LocalTable.create(root, definition, {
      formatVersion: 3,
    });
    const table = await original.append([row, omitted], { format: 'avro' });
    const [{ file }] = await table.planFiles();
    const writer = decodeAvro(await readFile(new URL(file.path))).schema;
    const logicalFields = (incoming) =>
      incoming.map((field) => [
        field['iceberg-field-name'] ?? field.name,
        field['field-id'],
      ]);
    assert.deepEqual(
      logicalFields(writer.fields.slice(0, 3)),
      names.map((name, index) => [name, index + 1]),
    );
    const details = writer.fields[3];
    const children = avroNode(details.type).fields;
    assert.deepEqual(
      logicalFields(children),
      names.map((name, index) => [name, index + 5]),
    );
    assert.deepEqual(
      details.default,
      Object.fromEntries(
        children.map((child, index) => [child.name, 30 + index]),
      ),
    );
    assert.equal(new Set(writer.fields.map((field) => field.name)).size, 4);
    assert.deepEqual(
      await Array.fromAsync((await LocalTable.open(root)).scan()),
      [row, { ...omitted, details: values(30) }],
    );
  },
);

test(
  'keeps escaped partition fields distinct in the Avro manifest of a Parquet append',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-avro-partition-names-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 1,
          'field-id': 1000,
          name: 'a-b',
          transform: 'identity',
        },
        {
          'source-id': 2,
          'field-id': 1001,
          name: 'a_x2Db',
          transform: 'identity',
        },
      ],
    };
    const original = await LocalTable.create(root, schema, { partitionSpec });
    const row = { id: 7n, value: 'hello' };
    const table = await original.append([row], { format: 'parquet' });
    const snapshot = table.metadata.snapshots.at(-1);
    const [manifest] = readManifestList(
      await readFile(new URL(snapshot['manifest-list'])),
    );
    const writer = decodeAvro(await readFile(new URL(manifest.path))).schema;
    const fileSchema = avroNode(
      writer.fields.find((field) => field['field-id'] === 2).type,
    );
    const partition = avroNode(
      fileSchema.fields.find((field) => field['field-id'] === 102).type,
    );
    assert.deepEqual(
      partition.fields.map((field) => [
        field['iceberg-field-name'] ?? field.name,
        field['field-id'],
      ]),
      [
        ['a-b', 1000],
        ['a_x2Db', 1001],
      ],
    );
    assert.equal(new Set(partition.fields.map((field) => field.name)).size, 2);
    const opened = await LocalTable.open(root);
    const [{ file }] = await opened.planFiles();
    assert.deepEqual({ ...file.partition }, { 'a-b': 7n, a_x2Db: 'hello' });
    assert.deepEqual(
      await Array.fromAsync(
        opened.scan({ where: { op: 'eq', column: 'id', value: 7n } }),
      ),
      [row],
    );
  },
);
