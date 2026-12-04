import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  validateLegacyTableLayout,
  wireMetadata,
} from '../../dist/metadata/schema/schema-json.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: false }],
};

function versionOne(defaultSpecId) {
  return {
    'format-version': 1,
    location: 'file:///warehouse/table',
    schema,
    'partition-specs': [{ 'spec-id': 0, fields: [] }],
    ...(defaultSpecId === undefined
      ? {}
      : { 'default-spec-id': defaultSpecId }),
    snapshots: [{ 'snapshot-id': 1n, 'sequence-number': 1 }],
    'last-sequence-number': 1n,
  };
}

test('wires legacy specs and removes snapshot sequence numbers', () => {
  const wire = wireMetadata(versionOne(undefined));

  assert.deepEqual(wire['partition-spec'], []);
  assert.equal(wire.snapshots[0]['sequence-number'], undefined);
  assert.equal(Object.hasOwn(wire, 'last-sequence-number'), false);
  assert.throws(() => wireMetadata(versionOne(9)), {
    icebergCode: 'INVALID_METADATA',
  });
});

test('wires v4 statistics and validates legacy layouts', () => {
  const wire = wireMetadata({
    'format-version': 4,
    location: 'file:///warehouse/table',
    schema,
    'partition-specs': [{ 'spec-id': 0, fields: [] }],
    'default-spec-id': 0,
    properties: {},
    statistics: [],
  });
  assert.deepEqual(wire.statistics, []);

  const emptySpec = { 'spec-id': 0, fields: [] };
  const unsorted = { 'order-id': 0, fields: [] };
  const voidSpec = {
    'spec-id': 0,
    fields: [{
      'field-id': 1000,
      'source-id': 1,
      name: 'unused_id',
      transform: 'void',
    }],
  };
  assert.doesNotThrow(() =>
    validateLegacyTableLayout(schema, 1, voidSpec, unsorted));

  assert.throws(() => validateLegacyTableLayout(
    schema,
    1,
    { 'spec-id': -1, fields: [] },
    unsorted,
  ), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => validateLegacyTableLayout(
    schema,
    2,
    {
      'spec-id': 0,
      fields: [{
        'field-id': 1000,
        'source-id': 99,
        name: 'missing_source',
        transform: 'identity',
      }],
    },
    unsorted,
  ), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => validateLegacyTableLayout(
    schema,
    2,
    emptySpec,
    {
      'order-id': 0,
      fields: [{
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      }],
    },
  ), { icebergCode: 'INVALID_ARGUMENT' });
});
