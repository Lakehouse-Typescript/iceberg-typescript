import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  bucket, createMetadata, day, defineSchema, optional, partitionBy, required,
} from '../../dist/index.js';

test('schema IDs are assigned around explicit nested and collection IDs', () => {
  const schema = defineSchema([
    required('id', 'long'),
    optional('entries', {
      type: 'list',
      element: {
        type: 'struct',
        fields: [required('name', 'string', { id: 1 })],
      },
    }),
    optional('attributes', {
      type: 'map', key: 'string', value: 'string', keyId: 3,
    }),
  ], { identifierFields: ['id'] });

  const [id, entries, attributes] = schema.fields;
  assert.deepEqual(schema['identifier-field-ids'], [2]);
  assert.equal(id.id, 2);
  assert.equal(entries.id, 4);
  assert.equal(entries.type['element-id'], 5);
  assert.equal(entries.type.element.fields[0].id, 1);
  assert.equal(attributes.id, 6);
  assert.equal(attributes.type['key-id'], 3);
  assert.equal(attributes.type['value-id'], 7);
  assert.throws(() => defineSchema([
    required('a', 'int', { id: 1 }),
    optional('b', { type: 'list', element: 'int', elementId: 1 }),
  ]), { icebergCode: 'INVALID_METADATA' });
});

test('partition definitions bind to nested schema IDs and create metadata', () => {
  const schema = defineSchema([
    required('id', 'long'),
    required('event', {
      type: 'struct', fields: [required('time', 'timestamptz')],
    }),
  ]);
  const spec = partitionBy(schema, [
    bucket('id', 16), day(['event', 'time'], 'event_day'),
  ]);
  assert.deepEqual(spec.fields, [
    {
      'field-id': 1000, 'source-id': 1,
      name: 'id_bucket', transform: 'bucket[16]',
    },
    { 'field-id': 1001, 'source-id': 3, name: 'event_day', transform: 'day' },
  ]);
  assert.deepEqual(
    createMetadata('file:///table', schema, {
      partitionSpec: spec,
    })['partition-specs'],
    [spec],
  );
  assert.throws(() => partitionBy(schema, [day('missing')]), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});
