import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  storedParquetField,
  storedParquetFieldPath,
  storedParquetPrimitive,
  storedParquetType,
}
  from '../../dist/parquet/read/file/layout.js';

function stored(element) {
  return storedParquetPrimitive({
    element: { name: 'value', ...element },
    path: ['value'],
    children: [],
    count: 0,
  });
}

function tree(element, children = []) {
  return {
    element: { name: 'schema', ...element },
    path: [],
    children,
    count: 0,
  };
}

test('maps stored Parquet primitive annotations to Iceberg types', () => {
  const cases = [
    [{ type: 'BOOLEAN' }, 'boolean'],
    [{ type: 'INT32' }, 'int'],
    [{ type: 'INT64' }, 'long'],
    [{ type: 'FLOAT' }, 'float'],
    [{ type: 'DOUBLE' }, 'double'],
    [{ type: 'BYTE_ARRAY' }, 'binary'],
    [{ type: 'FIXED_LEN_BYTE_ARRAY', type_length: 2 }, 'fixed[2]'],
    [{ type: 'INT32', logical_type: { type: 'STRING' } }, 'string'],
    [{ type: 'INT32', converted_type: 'UTF8' }, 'string'],
    [{ type: 'INT32', logical_type: { type: 'DATE' } }, 'date'],
    [{ type: 'INT32', converted_type: 'DATE' }, 'date'],
    [{ type: 'FIXED_LEN_BYTE_ARRAY', logical_type: { type: 'UUID' } },
      'uuid'],
    [{ type: 'INT32', logical_type: { type: 'NULL' } }, 'unknown'],
    [{ logical_type: { type: 'FILE' } }, 'file'],
    [{ type: 'FIXED_LEN_BYTE_ARRAY', type_length: 2,
      logical_type: { type: 'FLOAT16' } }, 'float'],
    [{ type: 'INT32', logical_type: { type: 'TIME', unit: 'MICROS',
      isAdjustedToUTC: false } }, 'time'],
    [{ type: 'INT32', logical_type: { type: 'TIME', unit: 'MILLIS',
      isAdjustedToUTC: true } }, 'time'],
    [{ type: 'INT32', converted_type: 'TIME_MICROS' }, 'time'],
    [{ type: 'INT32', converted_type: 'TIME_MILLIS' }, 'time'],
    [{ type: 'INT64', logical_type: { type: 'TIMESTAMP', unit: 'NANOS',
      isAdjustedToUTC: true } }, 'timestamptz_ns'],
    [{ type: 'INT64', logical_type: { type: 'TIMESTAMP', unit: 'NANOS',
      isAdjustedToUTC: false } }, 'timestamp_ns'],
    [{ type: 'INT64', logical_type: { type: 'TIMESTAMP', unit: 'MICROS',
      isAdjustedToUTC: true } }, 'timestamptz'],
    [{ type: 'INT64', logical_type: { type: 'TIMESTAMP', unit: 'MILLIS',
      isAdjustedToUTC: false } }, 'timestamp'],
    [{ type: 'INT64', converted_type: 'TIMESTAMP_MICROS' }, 'timestamptz'],
    [{ type: 'INT64', converted_type: 'TIMESTAMP_MILLIS' }, 'timestamptz'],
    [{ type: 'INT32', logical_type: { type: 'DECIMAL', precision: 9,
      scale: 2 } }, 'decimal(9,2)'],
    [{ type: 'INT32', converted_type: 'DECIMAL', precision: 9, scale: 2 },
      'decimal(9,2)'],
    [{ type: 'INT32', logical_type: { type: 'INTEGER', bitWidth: 32,
      isSigned: true } }, 'int'],
    [{ type: 'INT64', logical_type: { type: 'INTEGER', bitWidth: 64,
      isSigned: true } }, 'long'],
    ...['INT_8', 'INT_16', 'INT_32'].map((convertedType) => [
      { type: 'INT32', converted_type: convertedType }, 'int',
    ]),
    [{ type: 'INT64', converted_type: 'INT_64' }, 'long'],
  ];
  for (const [element, expected] of cases) {
    assert.equal(stored(element), expected, JSON.stringify(element));
  }
});

test('rejects stored annotations that do not identify a supported type', () => {
  for (const [element, code] of [
    [{ type: 'FIXED_LEN_BYTE_ARRAY' }, 'INVALID_METADATA'],
    [{ type: 'INT32', logical_type: { type: 'TIME', unit: 'NANOS',
      isAdjustedToUTC: false } }, 'UNSUPPORTED_FEATURE'],
    [{ type: 'FIXED_LEN_BYTE_ARRAY', type_length: 1,
      logical_type: { type: 'FLOAT16' } }, 'UNSUPPORTED_FEATURE'],
    [{ type: 'INT32', logical_type: { type: 'DECIMAL', precision: 9,
      scale: -1 } }, 'UNSUPPORTED_FEATURE'],
    [{ type: 'INT96', logical_type: { type: 'INTEGER', bitWidth: 32,
      isSigned: true } }, 'UNSUPPORTED_FEATURE'],
    [{ type: 'INT32', logical_type: { type: 'FILE' } }, 'UNSUPPORTED_FEATURE'],
  ]) {
    assert.throws(() => stored(element), {
      icebergCode: code,
    }, JSON.stringify(element));
  }
});

test('resolves direct and nested Parquet fields by their stored IDs', () => {
  const leaf = tree({
    name: 'value',
    field_id: 3,
    type: 'INT64',
    repetition_type: 'OPTIONAL',
  });
  const group = tree({ name: 'details', field_id: 2 }, [leaf]);
  const root = tree({ name: 'schema', num_children: 1 }, [group]);

  assert.equal(storedParquetField(root, []), root);
  assert.equal(storedParquetField(root, [2, 3]), leaf);
  assert.equal(storedParquetType(root, [2, 3]), 'long');
  assert.equal(storedParquetField(root, [2, 99]), undefined);
  assert.equal(storedParquetFieldPath(root, 99), undefined);
  assert.deepEqual(storedParquetFieldPath(root, 3), [
    {
      id: 2,
      name: 'details',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 3, name: 'value', required: false, type: 'long' }],
      },
    },
    { id: 3, name: 'value', required: false, type: 'long' },
  ]);

  const repeated = tree({
    name: 'ignored', field_id: 3, type: 'INT64', repetition_type: 'REPEATED',
  });
  assert.equal(storedParquetFieldPath(tree({ name: 'schema' }, [repeated]), 3),
    undefined);
  assert.throws(() => storedParquetFieldPath(
    tree({ name: 'schema' }, [leaf, tree({
      name: 'duplicate', field_id: 3, type: 'INT32',
    })]),
    3,
  ), { icebergCode: 'CORRUPT_DATA', message: /Duplicate stored Parquet/ });
});
