import assert from 'node:assert/strict';
import test from 'node:test';
import {
  planFlatIndexedParquetRead,
  planFlatParquetRead,
  planNestedParquetRead,
} from '../../dist/parquet/read/file/chunk-plan.js';

function chunk(name, offset = 20n, options = {}) {
  const path = options.path ?? [name];
  const dataPageOffset = options.dataPageOffset ?? offset;
  const size = options.size ?? 10n;
  return {
    file_offset: offset,
    ...(options.filePath !== undefined && { file_path: options.filePath }),
    ...(options.encrypted && { encrypted_column_metadata: Uint8Array.of(1) }),
    meta_data: options.missingMetadata ? undefined : {
      type: options.type ?? 'INT32',
      encodings: ['PLAIN'],
      path_in_schema: path,
      codec: 'UNCOMPRESSED',
      num_values: 2n,
      total_uncompressed_size: size,
      total_compressed_size: size,
      data_page_offset: dataPageOffset,
      ...(options.dictionaryPageOffset !== undefined && {
        dictionary_page_offset: options.dictionaryPageOffset,
      }),
    },
  };
}

function metadata(fields, columns, rows = 2n) {
  return {
    version: 1,
    schema: [{ name: 'schema', num_children: fields.length }, ...fields],
    num_rows: rows,
    row_groups: [{ columns, num_rows: rows, total_byte_size: 20n }],
    metadata_length: 0,
  };
}

function nestedMetadata(columns, rows = 2n) {
  return {
    version: 1,
    schema: [{ name: 'schema', num_children: 1 }, ...nestedFields],
    num_rows: rows,
    row_groups: [{ columns, num_rows: rows, total_byte_size: 20n }],
    metadata_length: 0,
  };
}

const flatField = { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' };
const nestedFields = [
  { name: 'record', num_children: 1, repetition_type: 'OPTIONAL' },
  { name: 'value', type: 'INT32', repetition_type: 'REQUIRED' },
];

test('flat planning rejects invalid layouts and coalesces safe reads', () => {
  const valid = metadata([flatField], [chunk('id')]);
  assert.equal(planFlatParquetRead(valid, undefined, 100).length, 1);
  assert.deepEqual(planFlatParquetRead(valid, ['other'], 100), []);

  assert.equal(planFlatParquetRead(metadata([], [chunk('id')]), undefined,
    100), undefined);
  assert.equal(planFlatParquetRead({
    ...valid,
    schema: [{ name: 'schema', num_children: 2 }],
  }, undefined, 100), undefined);
  assert.equal(planFlatParquetRead(metadata([
    flatField,
    { ...flatField },
  ], []), undefined, 100), undefined);
  assert.equal(planFlatParquetRead(metadata([flatField], [],
    BigInt(Number.MAX_SAFE_INTEGER) + 1n), undefined, 100), undefined);
  assert.deepEqual(planFlatParquetRead(metadata([flatField], [], 0n),
    undefined, 100), []);

  for (const invalid of [
    chunk('id', 20n, { missingMetadata: true }),
    chunk('id', 20n, { filePath: 'external.parquet' }),
    chunk('id', 20n, { encrypted: true }),
    chunk('id', 20n, { path: ['record', 'id'] }),
    chunk('id', 20n, { path: [undefined] }),
    chunk('id', 20n, { type: 'INT64' }),
    chunk('missing'),
  ]) {
    assert.equal(
      planFlatParquetRead(metadata([flatField], [invalid]), undefined, 100),
      undefined,
    );
  }

  assert.throws(
    () => planFlatParquetRead(metadata([flatField], [chunk('id', 1n)]),
      undefined, 100),
    /Invalid Parquet byte range/,
  );
  assert.throws(
    () => planFlatParquetRead(metadata([
      flatField,
      { name: 'other', type: 'INT32', repetition_type: 'REQUIRED' },
    ], [chunk('id', 20n), chunk('other', 25n)]), undefined, 100),
    /Overlapping Parquet column ranges/,
  );
});

test('indexed planning validates page locations and falls back without indexes', () => {
  const valid = metadata([flatField], [chunk('id')]);
  const invalidLayout = {
    ...valid,
    schema: [{ name: 'schema', num_children: 2 }],
  };
  assert.equal(planFlatIndexedParquetRead(
    invalidLayout, undefined, 100, [[[0, 2]]], [],
  ), undefined);
  assert.equal(planFlatIndexedParquetRead(
    valid, undefined, 100, [], [],
  ), undefined);
  assert.deepEqual(planFlatIndexedParquetRead(
    valid, undefined, 100, [[]], [],
  ), { columns: [], runs: [] });

  const fallback = planFlatIndexedParquetRead(
    valid, undefined, 100, [[[0, 2]]], [],
  );
  assert.deepEqual(fallback.columns[0].pages, [{
    offset: 20,
    end: 30,
    rowStart: 0,
    rowEnd: 2,
  }]);

  const path = JSON.stringify(['id']);
  const locations = (pages) => [{ [path]: pages }];
  assert.equal(planFlatIndexedParquetRead(
    valid,
    undefined,
    100,
    [[[0, 2]]],
    locations([{ offset: 21n, compressed_page_size: 9,
      first_row_index: 0n }]),
  ), undefined);
  assert.equal(planFlatIndexedParquetRead(
    metadata([flatField], [chunk('id', 20n, {
      dictionaryPageOffset: 30n,
    })]),
    undefined,
    100,
    [[[0, 2]]],
    locations([{ offset: 20n, compressed_page_size: 10,
      first_row_index: 0n }]),
  ), undefined);
  assert.equal(planFlatIndexedParquetRead(
    valid,
    undefined,
    100,
    [[[0, 2]]],
    locations([{ offset: 20n, compressed_page_size: 0,
      first_row_index: 0n }]),
  ), undefined);
  assert.equal(planFlatIndexedParquetRead(
    valid,
    undefined,
    100,
    [[[0, 2]]],
    locations([{ offset: 20n, compressed_page_size: 10,
      first_row_index: -1n }]),
  ), undefined);

  const indexed = planFlatIndexedParquetRead(
    metadata([flatField], [chunk('id', 10n, {
      dataPageOffset: 20n,
      dictionaryPageOffset: 10n,
      size: 40n,
    })]),
    undefined,
    100,
    [[[0, 1], [1, 2]]],
    locations([
      { offset: 20n, compressed_page_size: 10, first_row_index: 0n },
      { offset: 30n, compressed_page_size: 20, first_row_index: 1n },
    ]),
  );
  assert.deepEqual(indexed.columns[0].pages, [{
    offset: 10,
    end: 20,
    rowStart: 0,
    rowEnd: 0,
  }, {
    offset: 20,
    end: 50,
    rowStart: 0,
    rowEnd: 2,
  }]);
  assert.ok(planFlatIndexedParquetRead(
    metadata([flatField], [chunk('id', 10n, {
      dataPageOffset: 20n,
      dictionaryPageOffset: 10n,
      size: 40n,
    })]),
    undefined,
    100,
    [[[1, 2]]],
    locations([
      { offset: 20n, compressed_page_size: 10, first_row_index: 0n },
      { offset: 30n, compressed_page_size: 20, first_row_index: 1n },
    ]),
  ));
});

test('nested planning handles empty, invalid, and indexed group layouts', () => {
  const flat = metadata([flatField], [chunk('id')]);
  assert.equal(planNestedParquetRead(flat, undefined, 100), undefined);

  const valid = nestedMetadata([chunk('value', 20n, {
    path: ['record', 'value'],
  })]);
  const nested = planNestedParquetRead(valid, undefined, 100);
  assert.equal(nested.fields.length, 1);
  assert.equal(nested.fields[0].ranges[0][1], 2);
  assert.equal(planNestedParquetRead(valid, [], 100), undefined);
  assert.equal(planNestedParquetRead(
    nestedMetadata([], BigInt(Number.MAX_SAFE_INTEGER) + 1n),
    undefined,
    100,
  ), undefined);
  assert.deepEqual(planNestedParquetRead(
    nestedMetadata([], 0n), undefined, 100,
  ), { fields: [], runs: [] });
  assert.deepEqual(planNestedParquetRead(
    nestedMetadata([chunk('value', 20n, {
      path: ['record', 'value'],
    })]),
    undefined,
    100,
    [[]],
  ), { fields: [], runs: [] });

  for (const invalid of [
    chunk('value', 20n, {
      path: ['record', 'value'],
      missingMetadata: true,
    }),
    chunk('value', 20n, {
      path: ['record', 'value'],
      filePath: 'other.parquet',
    }),
  ]) {
    assert.equal(planNestedParquetRead(
      nestedMetadata([invalid]), undefined, 100,
    ), undefined);
  }
  assert.throws(
    () => planNestedParquetRead(nestedMetadata([
      chunk('value', 20n, { path: ['record', 'value'] }),
      chunk('value', 40n, { path: ['record', 'value'] }),
    ]), undefined, 100),
    /Duplicate Parquet column chunk/,
  );
  assert.equal(planNestedParquetRead(
    nestedMetadata([chunk('other', 20n)]), undefined, 100,
  ), undefined);
  assert.equal(planNestedParquetRead(
    nestedMetadata([chunk('value', 20n, {
      path: ['record', 'value'],
      type: 'INT64',
    })]),
    undefined,
    100,
  ), undefined);

  const path = JSON.stringify(['record', 'value']);
  assert.equal(planNestedParquetRead(
    valid,
    undefined,
    100,
    [[ [0, 2] ]],
    [{ [path]: [{
      offset: 21n,
      compressed_page_size: 9,
      first_row_index: 0n,
    }] }],
  ), undefined);
});
