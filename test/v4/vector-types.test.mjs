import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createMetadata } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { scanArrow } from '../../dist/entrypoints/arrow.js';
import { decodeAvro, decodeRows, encodeRows }
  from '../../dist/entrypoints/avro.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { decodeParquetRows } from '../../dist/parquet/read/plaintext.js';
import { parseParquetFooter } from '../../dist/parquet/read/file/footer.js';

const elements = [
  ['int8', [-128, 0, 127]],
  ['int16', [-32768, 0, 32767]],
  ['int32', [-2147483648, 0, 2147483647]],
  ['int64', [-(1n << 63n), 0n, (1n << 63n) - 1n]],
  ['float16', [-0, 0.5, 65504]],
  ['float32', [-0, 0.5, 1.25]],
  ['float64', [-0, 0.5, Number.MAX_VALUE]],
];

const schemaFor = (type) => ({
  type: 'struct', 'schema-id': 0,
  fields: [{ id: 1, name: 'embedding', type, required: false }],
});

for (const [element, values] of elements) {
  const type = `vector(${element}, 3)`;
  const schema = schemaFor(type);
  const rows = [{ embedding: values }, { embedding: null }];

  test(`round trips ${type} through Avro and Parquet`, async () => {
    const avro = decodeAvro(encodeRows(schema, rows));
    assert.deepEqual([...decodeRows(avro, schema)], rows);
    const bytes = encodeParquet(schema, rows);
    const decoded = await Array.fromAsync(decodeParquetRows(bytes, schema));
    assert.deepEqual(decoded, rows);
    const size = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
      .getUint32(bytes.length - 8, true);
    const { metadata: footer } = parseParquetFooter(
      bytes.subarray(bytes.length - 8 - size, bytes.length - 8),
    );
    const vector = footer.schema.find((item) => item.field_id === 1);
    assert.deepEqual(vector.logical_type, {
      type: 'FINITE_VECTOR', numElements: 3,
    });
    const element = footer.schema.find((item) => item.name === 'element');
    assert.equal(element.repetition_type, 'REQUIRED');
  });

  test(`validates ${type} values and metadata`, () => {
    assert.throws(() =>
      createMetadata('file:///table', schema, { formatVersion: 3 }));
    assert.throws(() => encodeRows(schema, [{ embedding: [1, 2] }]));
    assert.throws(() => encodeParquet(schema, [{ embedding: [1, null, 2] }]));
    assert.throws(() => encodeRows(schema, [{ embedding: [1, Infinity, 2] }]));
  });
}

test('rejects invalid vector types and non-null defaults', () => {
  for (const type of [
    'vector(int8, 0)', 'vector(int8, -1)', 'vector(decimal, 2)',
  ]) {
    assert.throws(() => createMetadata('file:///table', schemaFor(type), {
      formatVersion: 4,
    }));
  }
  const schema = schemaFor('vector(float32, 2)');
  schema.fields[0]['initial-default'] = [1, 2];
  assert.throws(() =>
    createMetadata('file:///table', schema, { formatVersion: 4 }));
  assert.throws(() => encodeParquet(schemaFor('vector(float16, 1)'), [
    { embedding: [65520] },
  ]));
  assert.throws(() => encodeRows(schemaFor('vector(int8, 1)'), [
    { embedding: [128] },
  ]));
});

test('keeps vectors distinct from lists in Parquet', async () => {
  const vector = schemaFor('vector(float32, 2)');
  const list = schemaFor({
    type: 'list', 'element-id': 2, 'element-required': true, element: 'float',
  });
  const bytes = encodeParquet(list, [{ embedding: [1, 2] }]);
  await assert.rejects(async () =>
    Array.fromAsync(decodeParquetRows(bytes, vector)));
});

for (const format of ['avro', 'parquet']) {
  test(`scans vector values and lineage from ${format}`, async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-vector-table-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    let table = await LocalTable.create(path, schemaFor('vector(float32, 3)'), {
      formatVersion: 4,
    });
    const rows = [
      { embedding: [1, 2, 3] },
      { embedding: [4, 5, 6] },
      { embedding: null },
    ];
    table = await table.append(rows, { format });
    assert.deepEqual(await Array.fromAsync(table.scan()), rows);
    assert.deepEqual(await Array.fromAsync(table.scan({
      where: { op: 'eq', column: 'embedding', value: [1, 2, 3] },
    })), [rows[0]]);
    assert.deepEqual(await Array.fromAsync(table.scan({
      where: { op: 'in', column: 'embedding', values: [[4, 5, 6]] },
    })), [rows[1]]);
    await assert.rejects(async () => Array.fromAsync(table.scan({
      where: { op: 'lt', column: 'embedding', value: [1, 2, 3] },
    })));
    const [arrow] = await Array.fromAsync(scanArrow(table, { lineage: true }));
    assert.deepEqual(arrow.schema.fields.map((field) => field.name), [
      'embedding', '_row_id', '_last_updated_sequence_number',
      '_last_updated_timestamp',
    ]);
    const embedding = arrow.getChild('embedding').get(0);
    assert.deepEqual([...embedding], rows[0].embedding);
    const [lineage] = await Array.fromAsync(table.scan({ lineage: true }));
    assert.equal(arrow.getChild('_last_updated_timestamp').data[0].values[0],
      lineage._last_updated_timestamp);
  });
}

test('preserves vector element widths in Arrow', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-arrow-vector-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  const schema = {
    type: 'struct', 'schema-id': 0,
    fields: elements.map(([element], index) => ({
      id: index + 1, name: element, type: `vector(${element}, 3)`,
      required: false,
    })),
  };
  const row = Object.fromEntries(elements);
  let table = await LocalTable.create(path, schema, { formatVersion: 4 });
  table = await table.append([row, {}]);
  const [batch] = await Array.fromAsync(scanArrow(table));
  const widths = ['Int8', 'Int16', 'Int32', 'Int64', 'Float16', 'Float32',
    'Float64'];
  for (const [index, [element, values]] of elements.entries()) {
    const field = batch.schema.fields[index];
    assert.equal(field.type.children[0].type.toString(), widths[index]);
    const column = batch.getChild(element);
    assert.deepEqual([...column.get(0)], values);
    assert.equal(column.get(1), null);
  }
});
