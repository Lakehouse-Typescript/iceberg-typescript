import assert from 'node:assert/strict';
import test from 'node:test';
import { compileLayout } from '../../dist/avro/schema/compile-layout.js';
import { compile } from '../../dist/avro/schema/type.js';

const schema = {
  type: 'record',
  name: 'Defaults',
  aliases: ['PreviousDefaults'],
  fields: [
    { name: 'count', type: 'long', default: 12 },
    { name: 'binary', type: 'bytes', default: '\u00ff' },
    {
      name: 'token',
      type: { type: 'fixed', name: 'Token', size: 2 },
      default: 'ok',
    },
    { name: 'choice', type: ['null', 'int'], default: null },
    {
      name: 'items', type: { type: 'array', items: 'int' }, default: [1, 2],
    },
    { name: 'emptyItems', type: { type: 'array', items: 'int' }, default: [] },
    { name: 'lookup', type: { type: 'map', values: 'int' }, default: { a: 1 } },
    { name: 'emptyLookup', type: { type: 'map', values: 'int' }, default: {} },
    {
      name: 'details',
      type: {
        type: 'record',
        name: 'Details',
        fields: [
          { name: 'value', type: 'int', default: 3 },
          { name: 'label', type: 'string', default: 'default label' },
        ],
      },
      default: { value: 9 },
    },
    {
      name: 'state',
      type: { type: 'enum', name: 'State', symbols: ['ready', 'done'] },
      default: 'ready',
    },
  ],
};

test('encodes valid Avro defaults for primitive and complex layouts', () => {
  const layout = compileLayout(schema, false);
  assert.deepEqual(layout.aliases, ['PreviousDefaults']);
  assert.deepEqual(layout.fields.map(({ name }) => name), [
    'count', 'binary', 'token', 'choice', 'items', 'emptyItems',
    'lookup', 'emptyLookup', 'details', 'state',
  ]);
  for (const field of layout.fields) {
    assert.ok(Buffer.isBuffer(field.initial?.bytes), field.name);
  }
  assert.deepEqual(layout.fields[1].initial.bytes, Buffer.from([2, 255]));
  assert.deepEqual(layout.fields[2].initial.bytes, Buffer.from('ok'));
});

test('omits field defaults when compiling a complete Avro layout', () => {
  const layout = compileLayout(schema, true);
  assert.ok(layout.fields.every(({ initial }) => initial === undefined));
});

test('rejects invalid Avro long and union defaults', () => {
  assert.throws(() => compile({
    type: 'record',
    name: 'LongStringDefault',
    fields: [{ name: 'count', type: 'long', default: '12' }],
  }), { icebergCode: 'INVALID_ARGUMENT' });

  assert.throws(() => compile({
    type: 'record',
    name: 'InvalidUnionDefault',
    fields: [{ name: 'value', type: ['null', 'int'], default: true }],
  }), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Invalid Avro union default',
  });
});

test('rejects invalid named types and duplicate record field names', () => {
  assert.throws(() => compile({
    type: 'record',
    name: 'invalid-name',
    fields: [],
  }), { icebergCode: 'INVALID_ARGUMENT' });

  assert.throws(() => compile({
    type: 'record',
    name: 'RepeatedFields',
    fields: [
      { name: 'value', type: 'int' },
      { name: 'value', type: 'string' },
    ],
  }), { icebergCode: 'INVALID_ARGUMENT' });
});
