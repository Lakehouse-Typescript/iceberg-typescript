import assert from 'node:assert/strict';
import test from 'node:test';
import {
  orderedParquetBounds,
  parquetColumnSizes,
  parquetFieldName,
  parquetRowGroupMidpoint,
  parquetRowGroupOffsets,
  parquetSchemaPaths,
  readParquetBound,
} from '../../dist/parquet/layout.js';

test('decodes physical Parquet bounds and rejects invalid widths', () => {
  const bytes = (size, write) => {
    const buffer = Buffer.alloc(size);
    write?.(buffer);
    return buffer;
  };
  assert.equal(readParquetBound({ type: 'BOOLEAN' }, bytes(0)), undefined);
  assert.equal(readParquetBound({ type: 'BOOLEAN' }, Buffer.from([0])), false);
  assert.equal(readParquetBound({ type: 'BOOLEAN' }, Buffer.from([1])), true);
  assert.equal(
    readParquetBound({ type: 'BOOLEAN' }, Buffer.from([2])),
    undefined,
  );
  assert.equal(readParquetBound({ type: 'INT32' }, bytes(4, (b) =>
    b.writeInt32LE(-17))), -17);
  assert.equal(readParquetBound({ type: 'INT32' }, bytes(3)), undefined);
  assert.equal(readParquetBound({ type: 'INT64' }, bytes(8, (b) =>
    b.writeBigInt64LE(-17n))), -17n);
  assert.equal(readParquetBound({ type: 'INT64' }, bytes(7)), undefined);
  assert.equal(readParquetBound({ type: 'FLOAT' }, bytes(4, (b) =>
    b.writeFloatLE(1.25))), 1.25);
  assert.equal(readParquetBound({ type: 'FLOAT' }, bytes(3)), undefined);
  assert.equal(readParquetBound({ type: 'DOUBLE' }, bytes(8, (b) =>
    b.writeDoubleLE(1.25))), 1.25);
  assert.equal(readParquetBound({ type: 'DOUBLE' }, bytes(7)), undefined);
  assert.deepEqual(
    readParquetBound({ type: 'BYTE_ARRAY' }, Buffer.from([1, 2])),
    Buffer.from([1, 2]),
  );
  assert.deepEqual(
    readParquetBound({ type: 'FIXED_LEN_BYTE_ARRAY', type_length: 2 },
      Buffer.from([1, 2])),
    Buffer.from([1, 2]),
  );
  assert.equal(readParquetBound({
    type: 'FIXED_LEN_BYTE_ARRAY', type_length: 3,
  }, Buffer.from([1, 2])), undefined);
});

test('selects ordered bounds and omits synthetic Parquet path names', () => {
  const legacyMin = Buffer.from([1]);
  const legacyMax = Buffer.from([9]);
  const minValue = Buffer.from([2]);
  const maxValue = Buffer.from([8]);
  const stats = { legacyMin, legacyMax, minValue, maxValue };
  assert.deepEqual(orderedParquetBounds({ type: 'INT32' }, stats, false), [
    undefined, undefined,
  ]);
  assert.deepEqual(orderedParquetBounds({ type: 'INT64' }, stats, undefined), [
    legacyMin, legacyMax,
  ]);
  assert.deepEqual(orderedParquetBounds({ type: 'INT32' }, stats, true), [
    minValue, maxValue,
  ]);
  assert.deepEqual(orderedParquetBounds({ type: 'BYTE_ARRAY' }, stats, true), [
    minValue, maxValue,
  ]);
  assert.deepEqual(orderedParquetBounds({ type: 'BYTE_ARRAY' }, {
    legacyMin, legacyMax,
  }, undefined), [undefined, undefined]);

  assert.equal(parquetFieldName([]), undefined);
  const field = (name, fieldId) => ({ element: { name, field_id: fieldId } });
  assert.equal(parquetFieldName([field('root', undefined)]), undefined);
  assert.equal(parquetFieldName([
    field('root', 1), field('array', undefined), field('element', 2),
  ]), 'root.element');
});

test('builds leaf paths and accumulates sizes only for identified columns', () => {
  const schema = [
    { name: 'root', num_children: 2 },
    { name: 'id', type: 'INT32', field_id: 1 },
    { name: 'label', type: 'BYTE_ARRAY', field_id: 2 },
  ];
  const paths = parquetSchemaPaths(schema);
  assert.equal(paths.size, 2);
  assert.deepEqual(paths.get('["id"]')?.map(({ element }) => element.name), [
    'root', 'id',
  ]);

  const meta = (path, size) => ({
    path_in_schema: path,
    total_compressed_size: BigInt(size),
    data_page_offset: 4n,
  });
  const metadata = {
    schema,
    row_groups: [{ columns: [
      {},
      { meta_data: meta(['unknown'], 100) },
      { meta_data: meta(['id'], 7) },
      { meta_data: meta(['id'], 11) },
      { meta_data: meta(['label'], 5) },
    ] }],
  };
  assert.deepEqual(parquetColumnSizes(metadata), new Map([
    [1, 18n], [2, 5n],
  ]));
});

test('orders row-group offsets and validates midpoint ranges', () => {
  const column = (offset, dictionaryPageOffset) => ({
    meta_data: {
      data_page_offset: BigInt(offset),
      total_compressed_size: 6n,
      ...(dictionaryPageOffset !== undefined && {
        dictionary_page_offset: dictionaryPageOffset,
      }),
    },
  });
  assert.deepEqual(parquetRowGroupOffsets({ row_groups: [
    { columns: [column(10, 4n)] },
    { columns: [column(20)] },
    { columns: [column(5, 5n)] },
    { columns: [column(20)] },
  ] }), [4n, 5n, 20n, 20n]);
  assert.deepEqual(parquetRowGroupOffsets({ row_groups: [] }), []);
  assert.throws(() => parquetRowGroupOffsets({ row_groups: [
    { columns: [{}] },
  ] }), { icebergCode: 'CORRUPT_DATA' });

  assert.equal(parquetRowGroupMidpoint({
    columns: [column(10, 4n)], total_compressed_size: 6n,
  }), 7n);
  assert.equal(parquetRowGroupMidpoint({
    columns: [column(10, 0n)],
  }), 13n);
  assert.equal(parquetRowGroupMidpoint({
    columns: [column(10)], total_compressed_size: 8n,
  }), 14n);
  assert.equal(parquetRowGroupMidpoint({
    columns: [], file_offset: 8n, total_compressed_size: 6n,
  }), 11n);
  assert.throws(() => parquetRowGroupMidpoint({
    columns: [], total_compressed_size: 6n,
  }), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => parquetRowGroupMidpoint({
    columns: [column(10)], total_compressed_size: 0n,
  }), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => parquetRowGroupMidpoint({
    columns: [{ }],
  }), { icebergCode: 'CORRUPT_DATA' });
});
