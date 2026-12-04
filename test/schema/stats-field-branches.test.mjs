import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  appendStatsOnlyFields,
  statsOnlyFieldType,
  validateStatsOnlyFields,
} from '../../dist/metadata/metrics/fields.js';

const sourceSchema = (types = ['int', 'string']) => ({
  type: 'struct',
  'schema-id': 0,
  fields: types.map((type, index) => ({
    id: index + 1,
    name: `source_${index + 1}`,
    type,
    required: true,
  })),
});

const partitionFields = [
  { 'field-id': 1000, 'source-id': 1, name: 'identity', transform: 'identity' },
  {
    'field-id': 1001,
    'source-ids': [1, 2],
    name: 'multi',
    transform: 'bucket[16]',
  },
  { 'field-id': 1002, 'source-id': 1, name: 'custom', transform: 'custom' },
  { 'field-id': 1003, 'source-id': 99, name: 'missing', transform: 'identity' },
  { 'field-id': 1004, 'source-ids': [], name: 'empty', transform: 'custom' },
  { 'field-id': 1005, 'source-id': 1, name: 'void', transform: 'void' },
];

const tableMetadata = (overrides = {}) => ({
  'format-version': 4,
  'current-schema-id': 0,
  'last-column-id': 10,
  schemas: [sourceSchema()],
  'default-spec-id': 0,
  'partition-specs': [{ 'spec-id': 0, fields: partitionFields }],
  ...overrides,
});

test('validates and appends stats-only field definitions', () => {
  validateStatsOnlyFields(tableMetadata());
  assert.throws(
    () => validateStatsOnlyFields(tableMetadata({
      'format-version': 2,
      'stats-fields': [],
    })),
    /format version 3 or later/,
  );
  assert.throws(
    () => validateStatsOnlyFields({
      'format-version': 3,
      'current-schema-id': 0,
      'last-column-id': 0,
      'stats-fields': [],
    }),
    /Missing schema/,
  );

  validateStatsOnlyFields(tableMetadata({
    'stats-fields': [
      {
        'field-id': 3,
        type: 'partition-value',
        'partition-field-id': 1000,
      },
      {
        'field-id': 4,
        type: 'expr-value',
        'data-type': 'int',
        expr: { type: 'reference', id: 1 },
      },
    ],
  }));

  for (const field of [
    { 'field-id': 0, type: 'expr-value', 'data-type': 'int', expr: true },
    { 'field-id': 11, type: 'expr-value', 'data-type': 'int', expr: true },
    { 'field-id': 1, type: 'expr-value', 'data-type': 'int', expr: true },
    {
      'field-id': 3,
      type: 'partition-value',
      'partition-field-id': 999,
    },
    {
      'field-id': 3,
      type: 'partition-value',
      'partition-field-id': 1000,
      'data-type': 'int',
    },
    {
      'field-id': 3,
      type: 'expr-value',
      'data-type': 'file',
      expr: true,
    },
    {
      'field-id': 3,
      type: 'expr-value',
      'data-type': 'int',
      expr: { type: 'reference', id: 0 },
    },
  ]) {
    assert.throws(
      () => validateStatsOnlyFields(tableMetadata({ 'stats-fields': [field] })),
    );
  }

  const table = tableMetadata({ 'stats-fields': undefined });
  assert.strictEqual(appendStatsOnlyFields(table, []), table);
  assert.deepEqual(
    appendStatsOnlyFields(table, [
      { type: 'partition-value', 'partition-field-id': 1000 },
      {
        type: 'expr-value',
        'data-type': 'long',
        expr: { type: 'literal', value: 2n },
      },
    ])['stats-fields'],
    [
      { type: 'partition-value', 'partition-field-id': 1000, 'field-id': 11 },
      {
        type: 'expr-value',
        'data-type': 'long',
        expr: { type: 'literal', value: 2n },
        'field-id': 12,
      },
    ],
  );
});

test('infers stats-only field types from partition transforms', () => {
  const table = tableMetadata();
  assert.equal(
    statsOnlyFieldType(table, { type: 'expr-value', 'data-type': 'long' }),
    'long',
  );
  assert.equal(
    statsOnlyFieldType(table, { type: 'expr-value', 'data-type': 'invalid' }),
    undefined,
  );
  assert.equal(
    statsOnlyFieldType(table, {
      type: 'partition-value', 'partition-field-id': 1000,
    }),
    'int',
  );
  for (const fieldId of [1001, 1002, 1003, 1004, 1005, 9999]) {
    assert.equal(
      statsOnlyFieldType(table, {
        type: 'partition-value', 'partition-field-id': fieldId,
      }),
      undefined,
    );
  }
  assert.equal(
    statsOnlyFieldType(table, {
      type: 'partition-value', 'partition-field-id': 1002,
    }, (name, types) => name === 'custom' && types[0] === 'int'
      ? {
        type: 'long',
        deterministic: true,
        evaluate: (value) => BigInt(value),
      }
      : undefined),
    'long',
  );
  assert.equal(
    statsOnlyFieldType(table, {
      type: 'partition-value', 'partition-field-id': 1002,
    }, () => { throw new Error('unsupported custom transform'); }),
    undefined,
  );
});

test('promotes compatible stats types and ignores incompatible schemas', () => {
  const partitionSpec = [{
    'spec-id': 0,
    fields: [{
      'field-id': 1000,
      'source-id': 1,
      name: 'day',
      transform: 'identity',
    }],
  }];
  const field = { type: 'partition-value', 'partition-field-id': 1000 };
  assert.equal(statsOnlyFieldType(tableMetadata({
    schemas: [sourceSchema(['int']), sourceSchema(['long'])],
    'partition-specs': partitionSpec,
  }), field), 'long');
  assert.equal(statsOnlyFieldType(tableMetadata({
    schemas: [sourceSchema(['int']), sourceSchema(['string'])],
    'partition-specs': partitionSpec,
  }), field), undefined);

  const legacy = {
    'format-version': 1,
    'current-schema-id': 0,
    schema: sourceSchema(['int']),
    'partition-spec': partitionSpec[0].fields,
    'default-spec-id': 0,
  };
  assert.equal(statsOnlyFieldType(legacy, field), 'int');
});
