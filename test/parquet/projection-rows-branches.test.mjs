import assert from 'node:assert/strict';
import test from 'node:test';
import { parquetNativeColumns } from '../../dist/metadata/name-mapping.js';
import {
  markParquetFieldUnavailable,
  parquetSchema,
} from '../../dist/parquet/schema.js';
import { parquetRecordReader } from
  '../../dist/parquet/read/projection/rows.js';
import { packUtf8 } from '../../dist/rows/packed-utf8.js';

function tree(children, topLevel = children.length) {
  return parquetSchema({
    schema: [{ name: 'root', num_children: topLevel }, ...children],
  });
}

function options(native = 'nested', decimalFields = new Set()) {
  return {
    identity: new Map(),
    tableLocation: 's3://warehouse/table/',
    retainFileUris: false,
    parquetDecimalFields: decimalFields,
    aliases: new Map(),
    [parquetNativeColumns]: native,
  };
}

test(
  'reads unknown and unavailable fields and rejects incompatible FILEs',
  () => {
  const unknown = parquetRecordReader(
    tree([]),
    [{ id: 10, name: 'later', required: false, type: 'unknown' }],
    options(),
  );
  assert.deepEqual(unknown.row({}), { later: null });

  const source = tree([{
    name: 'value',
    field_id: 1,
    type: 'INT32',
    repetition_type: 'OPTIONAL',
  }]);
  markParquetFieldUnavailable(source.children[0]);
  const optional = parquetRecordReader(
    source,
    [{ id: 1, name: 'value', required: false, type: 'int' }],
    options(),
  );
  assert.deepEqual(optional.row({ value: 12 }), { value: null });

  const required = parquetRecordReader(
    source,
    [{ id: 1, name: 'value', required: true, type: 'int' }],
    options(),
  );
  assert.throws(() => required.row({ value: 12 }), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Missing required field value (ID 1)',
  });

  assert.throws(() => parquetRecordReader(
    tree([{
      name: 'file',
      field_id: 2,
      type: 'BYTE_ARRAY',
      logical_type: { type: 'FILE' },
      repetition_type: 'OPTIONAL',
    }]),
    [{ id: 2, name: 'file', required: false, type: 'string' }],
    options(),
  ), { icebergCode: 'UNSUPPORTED_FEATURE' });
  },
);

test('uses direct batches for required physical integer fields', () => {
  const source = tree([
    {
      name: 'left', field_id: 1, type: 'INT32',
      repetition_type: 'REQUIRED',
    },
    {
      name: 'right', field_id: 2, type: 'INT32',
      repetition_type: 'REQUIRED',
    },
  ]);
  const reader = parquetRecordReader(source, [
    { id: 1, name: 'left', required: true, type: 'int' },
    { id: 2, name: 'right', required: true, type: 'int' },
  ], options());
  const chunks = new Map([
    ['left', [{
      columnName: 'left', columnData: Int32Array.of(1, 2),
      rowStart: 0, rowEnd: 2,
    }]],
    ['right', [{
      columnName: 'right', columnData: Int32Array.of(3, 4),
      rowStart: 0, rowEnd: 2,
    }]],
  ]);
  const native = reader.fromChunks(chunks, 0, 2).readColumns(true)
    .takeNativeColumns(2, true);
  assert.deepEqual(native.map((values) => [...values]), [[1, 2], [3, 4]]);
});

test('reads Variant values and rejects invalid Parquet FILE targets', () => {
  const variantReader = parquetRecordReader(
    tree([{
      name: 'payload', field_id: 1, repetition_type: 'OPTIONAL',
      logical_type: { type: 'VARIANT' },
    }]),
    [{ id: 1, name: 'payload', required: false, type: 'variant' }],
    options(),
  );
  const variant = variantReader.row({
    payload: {
      metadata: Uint8Array.of(0),
      value: null,
      typed_value: null,
    },
  }).payload;
  assert.deepEqual([...variant.value], [0]);

  const file = tree([{
    name: 'file', field_id: 2, repetition_type: 'OPTIONAL',
    logical_type: { type: 'FILE' },
  }]);
  assert.throws(() => parquetRecordReader(
    file,
    [{ id: 2, name: 'file', required: false, type: 'file' }],
    options(),
  ), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => parquetRecordReader(
    file,
    [{
      id: 2,
      name: 'file',
      required: false,
      type: { type: 'struct', fields: [] },
    }],
    options(),
  ), { icebergCode: 'UNSUPPORTED_FEATURE' });
});

test(
  'reads canonical lists and native maps and validates their schemas',
  () => {
  const source = tree([
    {
      name: 'items',
      field_id: 1,
      repetition_type: 'OPTIONAL',
      logical_type: { type: 'LIST' },
      num_children: 1,
    },
    { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
    {
      name: 'element',
      field_id: 2,
      type: 'INT32',
      repetition_type: 'OPTIONAL',
    },
    {
      name: 'attrs',
      field_id: 3,
      repetition_type: 'OPTIONAL',
      logical_type: { type: 'MAP' },
      num_children: 1,
    },
    { name: 'key_value', repetition_type: 'REPEATED', num_children: 2 },
    {
      name: 'key',
      field_id: 4,
      type: 'BYTE_ARRAY',
      logical_type: { type: 'STRING' },
      repetition_type: 'REQUIRED',
    },
    {
      name: 'value',
      field_id: 5,
      type: 'INT32',
      repetition_type: 'OPTIONAL',
    },
  ], 2);
  const fields = [
    {
      id: 1,
      name: 'items',
      required: false,
      type: {
        type: 'list', 'element-id': 2, element: 'int',
        'element-required': false,
      },
    },
    {
      id: 3,
      name: 'attrs',
      required: false,
      type: {
        type: 'map', 'key-id': 4, key: 'string', 'value-id': 5,
        value: 'int', 'value-required': false,
      },
    },
  ];
  const reader = parquetRecordReader(source, fields, options());
  const row = reader.row({
    items: [1, null, 3],
    attrs: { key_value: [{ key: 'one', value: 1 }] },
  });
  assert.deepEqual(row.items, [1, null, 3]);
  assert.deepEqual([...row.attrs], [['one', 1]]);

  assert.throws(
    () => reader.row({ items: 3, attrs: { key_value: [] } }),
    { icebergCode: 'CORRUPT_DATA', message: 'Invalid Parquet list' },
  );
  assert.throws(() => parquetRecordReader(source, [{
    ...fields[0],
    type: { ...fields[0].type, 'element-id': 999 },
  }], options()).row({ items: [] }), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => parquetRecordReader(source, [{
    ...fields[1],
    type: { ...fields[1].type, 'key-id': 999 },
  }], options()).row({ attrs: { key_value: [] } }), {
    icebergCode: 'CORRUPT_DATA',
  });

  markParquetFieldUnavailable(source.children[1].children[0].children[1]);
  const missingValue = parquetRecordReader(source, [fields[1]], options());
  assert.deepEqual(
    [...missingValue.row({ attrs: { key_value: [{ key: 'one' }] } }).attrs],
    [['one', null]],
  );

  const unavailableListSource = tree([
    {
      name: 'items', field_id: 10, repetition_type: 'OPTIONAL',
      logical_type: { type: 'LIST' }, num_children: 1,
    },
    { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
    {
      name: 'element', field_id: 11, type: 'INT64',
      repetition_type: 'OPTIONAL',
    },
  ], 1);
  markParquetFieldUnavailable(
    unavailableListSource.children[0].children[0].children[0],
  );
  const unavailableList = (elementRequired) => parquetRecordReader(
    unavailableListSource,
    [{
      id: 10,
      name: 'items',
      required: false,
      type: {
        type: 'list', 'element-id': 11, element: 'long',
        'element-required': elementRequired,
      },
    }],
    options(),
  );
  assert.deepEqual(
    unavailableList(false).row({ items: [7] }).items,
    [null],
  );
  assert.throws(
    () => unavailableList(true).row({ items: [7] }),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.throws(
    () => unavailableList(false).row({ items: 7 }),
    { icebergCode: 'CORRUPT_DATA', message: 'Invalid Parquet list' },
  );
  assert.throws(
    () => unavailableList(true).row({ items: [null] }),
    { icebergCode: 'CORRUPT_DATA', message: 'Null required list element' },
  );
  },
);

test(
  'packs optional structs and preserves flattened rows for wide structs',
  () => {
  const stringSource = tree([
    {
      name: 'payload',
      field_id: 1,
      repetition_type: 'OPTIONAL',
      num_children: 1,
    },
    {
      name: 'label',
      field_id: 2,
      type: 'BYTE_ARRAY',
      logical_type: { type: 'STRING' },
      repetition_type: 'OPTIONAL',
    },
  ], 1);
  const stringField = {
    id: 1,
    name: 'payload',
    required: false,
    type: {
      type: 'struct',
      fields: [{ id: 2, name: 'label', required: false, type: 'string' }],
    },
  };
  const packed = packUtf8(['ok', null], 'Parquet');
  const stringPage = {
    columnName: 'label-column',
    columnData: ['ok', null],
    rowStart: 0,
    rowEnd: 2,
    packedUtf8: packed,
  };
  const stringReader = parquetRecordReader(
    stringSource,
    [stringField],
    options(),
  );
  const stringStructs = {
    schema: [],
    structs: new Map([[
      'payload', {
        optional: true,
        members: [{ name: 'label', column: 'label-column' }],
      },
    ]]),
    paths: new Map(),
  };
  const stringBatch = stringReader.fromChunks(
    new Map([['label-column', [stringPage]]]),
    0,
    2,
    stringStructs,
  );
  const [nativeString] = stringBatch.readColumns(true)
    .takeNativeColumns(2, true);
  assert.equal(nativeString.nullCount, 1);
  const stringRows = [];
  stringBatch.readRows()(stringRows, 2);
  assert.deepEqual(stringRows, [
    { payload: { label: 'ok' } },
    { payload: null },
  ]);

  const integerSource = tree([
    {
      name: 'payload', field_id: 10, repetition_type: 'OPTIONAL',
      num_children: 1,
    },
    {
      name: 'number', field_id: 11, type: 'INT32',
      repetition_type: 'OPTIONAL',
    },
  ], 1);
  const integerField = {
    id: 10,
    name: 'payload',
    required: false,
    type: {
      type: 'struct',
      fields: [{ id: 11, name: 'number', required: false, type: 'int' }],
    },
  };
  const integerStructs = {
    schema: [],
    structs: new Map([[
      'payload', {
        optional: true,
        members: [{ name: 'number', column: 'number-column' }],
      },
    ]]),
    paths: new Map(),
  };
  const integerPage = (columnData) => ({
    columnName: 'number-column', columnData, rowStart: 0, rowEnd: 2,
  });
  const integerReader = (required) => parquetRecordReader(
    integerSource,
    [{ ...integerField, required }],
    options(),
  );
  const packedIntegers = integerReader(false).fromChunks(
    new Map([['number-column', [integerPage(Int32Array.of(4, 5))]]]),
    0,
    2,
    integerStructs,
  ).readColumns(true).takeNativeColumns(2, true);
  assert.deepEqual([...packedIntegers[0].struct[0]], [4, 5]);
  assert.equal(packedIntegers[0].nullCount, 0);

  const nullablePage = integerPage([4, null]);
  const nullableIntegers = integerReader(false).fromChunks(
    new Map([['number-column', [nullablePage]]]),
    0,
    2,
    integerStructs,
  ).readColumns(true).takeNativeColumns(2, true);
  assert.equal(nullableIntegers[0].nullCount, 1);
  assert.equal(
    integerReader(true).fromChunks(
      new Map([['number-column', [nullablePage]]]),
      0,
      2,
      integerStructs,
    ).readColumns(true).takeNativeColumns(2, true),
    undefined,
  );

  const missingSource = tree([
    {
      name: 'payload', field_id: 20, repetition_type: 'REQUIRED',
      num_children: 1,
    },
    {
      name: 'present', field_id: 21, type: 'INT32',
      repetition_type: 'OPTIONAL',
    },
  ], 1);
  const missingField = {
    id: 20,
    name: 'payload',
    required: true,
    type: {
      type: 'struct',
      fields: [
        { id: 21, name: 'present', required: false, type: 'int' },
        { id: 22, name: 'absent', required: false, type: 'int' },
      ],
    },
  };
  const missingReader = parquetRecordReader(
    missingSource,
    [missingField],
    options(),
  );
  const missingChunks = new Map([['present-column', [{
    columnName: 'present-column',
    columnData: Int32Array.of(9),
    rowStart: 0,
    rowEnd: 1,
  }]]]);
  const missingStructs = {
    schema: [],
    structs: new Map([[
      'payload', {
        optional: false,
        members: [{ name: 'present', column: 'present-column' }],
      },
    ]]),
    paths: new Map(),
  };
  const missingRows = [];
  missingReader.fromChunks(missingChunks, 0, 1, missingStructs)
    .readRows()(missingRows, 1);
  assert.deepEqual(missingRows, [{ payload: { present: 9, absent: null } }]);

  const unusableString = stringReader.fromChunks(
    new Map([['label-column', [{
      columnName: 'label-column',
      columnData: ['ok'],
      rowStart: 0,
      rowEnd: 1,
    }]]]),
    0,
    1,
    stringStructs,
  );
  assert.equal(
    unusableString.readColumns(true).takeNativeColumns(1, true),
    undefined,
  );

  const count = 65;
  const childFields = Array.from({ length: count }, (_, index) => ({
    id: index + 2,
    name: `f${index}`,
    required: true,
    type: 'int',
  }));
  const wideSource = tree([
    {
      name: 'wide',
      field_id: 1,
      repetition_type: 'OPTIONAL',
      num_children: count,
    },
    ...childFields.map((field) => ({
      name: field.name,
      field_id: field.id,
      type: 'INT32',
      repetition_type: 'REQUIRED',
    })),
  ], 1);
  const wideReader = parquetRecordReader(
    wideSource,
    [{
      id: 1,
      name: 'wide',
      required: false,
      type: { type: 'struct', fields: childFields },
    }],
    options('flat'),
  );
  const members = childFields.map(({ name }, index) => ({
    name,
    column: `column-${index}`,
  }));
  const wideStructs = {
    schema: [],
    structs: new Map([['wide', { optional: true, members }]]),
    paths: new Map(),
  };
  const chunks = new Map(members.map(({ column }, index) => [column, [{
    columnName: column,
    columnData: index === 0 ? [null, 0] : [index, index],
    rowStart: 0,
    rowEnd: 2,
  }]]));
  const wideRows = [];
  wideReader.fromChunks(chunks, 0, 2, wideStructs).readRows()(wideRows, 2);
  assert.equal(wideRows[0].wide, null);
  assert.equal(Object.keys(wideRows[1].wide).length, count);
  assert.equal(wideRows[1].wide.f64, 64);
  },
);

test(
  'rejects empty flattened structs and returns no packed native struct',
  () => {
  const source = tree([{
    name: 'payload',
    field_id: 1,
    repetition_type: 'REQUIRED',
  }]);
  const reader = parquetRecordReader(
    source,
    [{
      id: 1,
      name: 'payload',
      required: true,
      type: { type: 'struct', fields: [] },
    }],
    options(),
  );
  const structs = {
    schema: [],
    structs: new Map([['payload', { optional: false, members: [] }]]),
    paths: new Map(),
  };
  assert.throws(
    () => reader.fromChunks(new Map(), 0, 1, structs).readColumns(true),
    {
      icebergCode: 'CORRUPT_DATA',
      message: 'Missing physical fields for Parquet struct payload',
    },
  );
  },
);
