import assert from 'node:assert/strict';
import { test } from 'node:test';
import { planTableReplacement } from '../../dist/catalog/replace-table.js';
import { buildInitialMetadata } from '../../dist/metadata/index.js';
import { MAX_USER_FIELD_ID } from '../../dist/metadata/schema/values.js';
import { fileChildCount } from '../../dist/values/file-value.js';

const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});
const schema = (...fields) => ({ 'schema-id': 0, type: 'struct', fields });
const partition = (source, name, transform = 'identity') => ({
  name,
  transform,
  'source-id': source,
});

function metadata(formatVersion, fields, partitionFields = []) {
  return buildInitialMetadata(
    'file:///warehouse/table',
    schema(...fields),
    {
      formatVersion,
      partitionSpec: { 'spec-id': 0, fields: partitionFields },
    },
  ).metadata;
}

test('replacement assigns nested IDs and reserves file field IDs', () => {
  const base = metadata(4, [
    field(1, 'shape', 'string'),
    field(2, 'items', {
      type: 'list',
      'element-id': 3,
      'element-required': false,
      element: 'string',
    }),
    field(4, 'attributes', {
      type: 'map',
      'key-id': 5,
      'value-id': 6,
      'value-required': false,
      key: 'string',
      value: 'long',
    }),
    field(7, 'asset', 'string'),
    field(8, 'tail', 'int'),
  ]);
  const proposal = schema(
    field(50, 'shape', {
      type: 'struct',
      fields: [field(51, 'score', 'int')],
    }),
    field(60, 'items', {
      type: 'list',
      'element-id': 61,
      'element-required': false,
      element: 'string',
    }),
    field(70, 'attributes', {
      type: 'map',
      'key-id': 71,
      'value-id': 72,
      'value-required': false,
      key: 'string',
      value: 'long',
    }),
    field(80, 'asset', 'file'),
    field(90, 'tail', 'int'),
  );

  const result = planTableReplacement(base, proposal, {
    sortOrder: {
      'order-id': 99,
      fields: [{
        'source-id': 90,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      }],
    },
  }, 'file:///warehouse/table');

  assert.equal(result.schemas.at(-1).fields[0].id, 9);
  assert.equal(result.schemas.at(-1).fields[0].type.fields[0].id, 10);
  assert.equal(result.schemas.at(-1).fields[1].id, 2);
  assert.equal(result.schemas.at(-1).fields[1].type['element-id'], 3);
  assert.equal(result.schemas.at(-1).fields[2].id, 4);
  assert.equal(result.schemas.at(-1).fields[2].type['key-id'], 5);
  assert.equal(result.schemas.at(-1).fields[2].type['value-id'], 6);
  assert.equal(result.schemas.at(-1).fields[3].id, 11);
  assert.equal(result['last-column-id'], 10 + 1 + fileChildCount);
  assert.equal(result['default-sort-order-id'], 1);
  assert.deepEqual(result['sort-orders'].at(-1).fields, [{
    'source-id': 8,
    transform: 'identity',
    direction: 'asc',
    'null-order': 'nulls-first',
  }]);
});

test('replacement reports exhausted user and file field IDs', () => {
  const full = metadata(3, [field(MAX_USER_FIELD_ID, 'id', 'int')]);
  assert.throws(
    () => planTableReplacement(
      full,
      schema(field(10, 'id', 'int'), field(11, 'new', 'int')),
      {},
      'file:///warehouse/table',
    ),
    (error) => error.icebergCode === 'DATA_SIZE_LIMIT',
  );

  const almostFull = metadata(
    4,
    [field(MAX_USER_FIELD_ID - 1, 'asset', 'string')],
  );
  assert.throws(
    () => planTableReplacement(
      almostFull,
      schema(field(10, 'asset', 'file')),
      {},
      'file:///warehouse/table',
    ),
    (error) => error.icebergCode === 'DATA_SIZE_LIMIT',
  );
});

test('v1 replacement reuses equivalent partition slots and avoids name collisions', () => {
  const base = metadata(
    1,
    [field(1, 'id', 'int')],
    [{ ...partition(1, 'key'), 'field-id': 1000 }],
  );
  const proposal = schema(field(10, 'id', 'int'));

  const sameName = planTableReplacement(base, proposal, {
    partitionSpec: { 'spec-id': 20, fields: [partition(10, 'key')] },
  }, 'file:///warehouse/table');
  assert.deepEqual(sameName['partition-spec'].map(({ name, transform }) => ({
    name,
    transform,
  })), [{ name: 'key', transform: 'identity' }]);

  const renamed = planTableReplacement(base, proposal, {
    partitionSpec: { 'spec-id': 20, fields: [partition(10, 'alias')] },
  }, 'file:///warehouse/table');
  assert.deepEqual(renamed['partition-spec'].map(({ name, transform }) => ({
    name,
    transform,
  })), [{ name: 'alias', transform: 'identity' }]);

  const collisions = planTableReplacement(
    metadata(
      1,
      [field(1, 'old', 'int'), field(2, 'next', 'int')],
      [{ ...partition(1, 'key'), 'field-id': 1000 }],
    ),
    schema(field(10, 'next', 'int'), field(11, 'last', 'int')),
    {
      partitionSpec: {
        'spec-id': 20,
        fields: [partition(10, 'key'), partition(11, 'key_1000')],
      },
    },
    'file:///warehouse/table',
  );
  assert.deepEqual(
    collisions['partition-spec'].map(({ name, transform }) => ({
      name,
      transform,
    })),
    [
      { name: 'key_1000_', transform: 'void' },
      { name: 'key', transform: 'identity' },
      { name: 'key_1000', transform: 'identity' },
    ],
  );
});

test('replacement accepts legacy schema collections and rejects downgrade', () => {
  const base = metadata(1, [field(1, 'id', 'int')]);
  delete base.schemas;
  const result = planTableReplacement(
    base,
    schema(field(10, 'id', 'int')),
    {},
    'file:///warehouse/table',
  );
  assert.deepEqual(result.schemas, [base.schema]);

  assert.throws(
    () => planTableReplacement(
      metadata(3, [field(1, 'id', 'int')]),
      schema(field(10, 'id', 'int')),
      { formatVersion: 2 },
      'file:///warehouse/table',
    ),
    /Cannot downgrade Iceberg during table replacement/,
  );
});
