import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeAvro,
  decodeRows,
  encodeAvro,
  encodeRows,
} from '../../dist/avro/index.js';

test('projects Avro date fields to nanosecond timestamps', () => {
  const writer = {
    type: 'record',
    name: 'ProjectionRow',
    fields: [{
      name: 'day',
      'field-id': 1,
      type: { type: 'int', logicalType: 'date' },
    }],
  };
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{
      id: 1, name: 'day', type: 'timestamp_ns', required: true,
    }],
  };
  const container = decodeAvro(encodeAvro(writer, [{ day: 2 }]));

  assert.deepEqual([...decodeRows(container, schema)], [
    { day: 172_800_000_000_000n },
  ]);
});

test('projects Avro variant records without changing their bytes', () => {
  const writer = {
    type: 'record',
    name: 'VariantRow',
    fields: [{
      name: 'value',
      'field-id': 1,
      type: {
        type: 'record',
        name: 'VariantValue',
        logicalType: 'variant',
        fields: [
          { name: 'metadata', type: 'bytes' },
          { name: 'value', type: 'bytes' },
        ],
      },
    }],
  };
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'value', type: 'variant', required: true }],
  };
  const expected = {
    metadata: Buffer.from([1, 2]),
    value: Buffer.from([3, 4]),
  };
  const container = decodeAvro(encodeAvro(writer, [{ value: expected }]));

  assert.deepEqual([...decodeRows(container, schema)], [{ value: expected }]);
});

test('reports nested and file fields in Avro layouts', () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'attachment', type: 'file', required: false },
      {
        id: 10,
        name: 'details',
        required: true,
        type: {
          type: 'struct',
          fields: [{ id: 11, name: 'code', type: 'int', required: true }],
        },
      },
    ],
  };
  const container = decodeAvro(encodeRows(schema, []));
  let layout;
  decodeRows(container, schema, {
    onFileLayout(value) {
      layout = value;
    },
  });

  assert.deepEqual([...layout.fieldIds].sort((a, b) => a - b), [
    2, 3, 4, 5, 6, 7, 11,
  ]);
  assert.deepEqual(
    [...decodeRows(container, schema, { resolveSchema: () => null })],
    [],
  );
});
