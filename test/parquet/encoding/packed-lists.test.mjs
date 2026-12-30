import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  packParquetUtf8List,
  packedUtf8ListElement,
} from '../../../dist/parquet/read/values/lists.js';
import { planParquetNestedField } from
  '../../../dist/parquet/read/values/nested.js';
import { parquetSchema } from '../../../dist/parquet/schema.js';
import { packUtf8 } from '../../../dist/rows/packed-utf8.js';

function listField() {
  const schema = parquetSchema({
    schema: [
      { name: 'schema', num_children: 1 },
      {
        name: 'items',
        num_children: 1,
        repetition_type: 'OPTIONAL',
        logical_type: { type: 'LIST' },
        field_id: 1,
      },
      { name: 'list', num_children: 1, repetition_type: 'REPEATED' },
      {
        name: 'element',
        type: 'BYTE_ARRAY',
        repetition_type: 'OPTIONAL',
        logical_type: { type: 'STRING' },
        field_id: 2,
      },
    ],
  });
  const root = planParquetNestedField(schema).root;
  const field = root.children[0];
  const leaf = field && packedUtf8ListElement(field);
  assert.ok(field);
  assert.ok(leaf);
  return { field, leaf };
}

test('packs UTF-8 list values, null lists, empty lists, and null elements', () => {
  const { field, leaf } = listField();
  const column = packParquetUtf8List(field, leaf, {
    rowStart: 10,
    rowEnd: 14,
    pages: [{
      definitions: Uint8Array.of(0, 1, 2, 3, 3),
      repetitions: Uint8Array.of(0, 0, 0, 0, 1),
      count: 5,
      values: ['hello', 'world'],
    }],
  });

  assert.equal(column.columnName, 'items');
  assert.equal(column.rowStart, 10);
  assert.equal(column.rowEnd, 14);
  assert.deepEqual(column.columnData, [null, [], [null], ['hello', 'world']]);
  assert.equal(column.packedUtf8List.nullCount, 1);
});

test('joins packed UTF-8 spans when a list continues onto another page', () => {
  const { field, leaf } = listField();
  const column = packParquetUtf8List(field, leaf, {
    rowStart: 0,
    rowEnd: 3,
    pages: [
      {
        definitions: Uint8Array.of(3),
        repetitions: Uint8Array.of(0),
        count: 1,
        packedUtf8: packUtf8(['first'], 'element'),
      },
      {
        definitions: Uint8Array.of(3, 1, 0),
        repetitions: Uint8Array.of(1, 0, 0),
        count: 3,
        packedUtf8: packUtf8(['second'], 'element'),
      },
    ],
  });

  assert.deepEqual(column.columnData, [['first', 'second'], [], null]);
});

test('declines non-list, non-string, and oversized packed list columns', () => {
  const { field, leaf } = listField();
  assert.equal(packedUtf8ListElement({
    ...field,
    element: { ...field.element, logical_type: { type: 'MAP' } },
  }), undefined);
  assert.equal(packedUtf8ListElement({
    ...field,
    children: [],
  }), undefined);
  assert.equal(packParquetUtf8List(field, leaf, {
    rowStart: 0,
    rowEnd: 4_194_305,
    pages: [],
  }), undefined);
});

test('rejects incomplete or inconsistent Parquet list level streams', () => {
  const { field, leaf } = listField();
  assert.throws(() => packParquetUtf8List(field, leaf, {
    rowStart: 0,
    rowEnd: 1,
    pages: [{ repetitions: Uint8Array.of(0), count: 1, values: [] }],
  }), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => packParquetUtf8List(field, leaf, {
    rowStart: 0,
    rowEnd: 1,
    pages: [{
      definitions: Uint8Array.of(3),
      repetitions: Uint8Array.of(1),
      count: 1,
      values: ['value'],
    }],
  }), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => packParquetUtf8List(field, leaf, {
    rowStart: 0,
    rowEnd: 1,
    pages: [{
      definitions: Uint8Array.of(3),
      repetitions: Uint8Array.of(0),
      count: 1,
      values: [],
    }],
  }), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => packParquetUtf8List(field, leaf, {
    rowStart: 0,
    rowEnd: 2,
    pages: [{
      definitions: Uint8Array.of(1),
      repetitions: Uint8Array.of(0),
      count: 1,
      values: [],
    }],
  }), { icebergCode: 'CORRUPT_DATA' });
});

test('falls back when a Parquet list page has no decoded values', () => {
  const { field, leaf } = listField();
  const column = packParquetUtf8List(field, leaf, {
    rowStart: 0,
    rowEnd: 1,
    pages: [{
      definitions: Uint8Array.of(1),
      repetitions: Uint8Array.of(0),
      count: 1,
    }],
  });
  assert.equal(column, undefined);
});
