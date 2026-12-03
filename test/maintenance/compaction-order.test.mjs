import assert from 'node:assert/strict';
import { test } from 'node:test';
import { compactionOrder } from '../../dist/maintenance/compaction/order.js';

const spec = { 'spec-id': 0, fields: [] };

function schema(type) {
  return {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'value', type, required: false }],
  };
}

test('orders all supported primitive clustering axes', () => {
  for (const [type, value] of [
    ['boolean', false],
    ['boolean', true],
    ['int', -7],
    ['date', '1970-01-02'],
    ['long', -7n],
    ['time', 7n],
    ['timestamp', -7n],
    ['timestamptz', -7n],
    ['timestamp_ns', -7n],
    ['timestamptz_ns', -7n],
    ['float', Number.NaN],
    ['float', 1.5],
    ['double', Number.NaN],
    ['double', -1.5],
    ['string', 'iceberg'],
    ['uuid', '00000000-0000-0000-0000-000000000001'],
    ['binary', Uint8Array.of(1, 2, 3)],
    ['fixed[3]', Uint8Array.of(1, 2, 3)],
  ]) {
    const order = compactionOrder(schema(type), spec, {
      strategy: 'z-order',
      columns: ['value'],
    });
    assert.equal(order({ value }).length, 8, type);
  }
});

test('handles Hilbert coordinates and null clustering values', () => {
  const definition = {
    ...schema('long'),
    fields: [
      { id: 1, name: 'x', type: 'long', required: false },
      { id: 2, name: 'y', type: 'long', required: false },
    ],
  };
  const order = compactionOrder(definition, spec, {
    strategy: 'hilbert',
    columns: ['x', 'y'],
  });
  assert.equal(order({ x: 1n, y: 0n }).length, 16);
  assert.equal(order({ x: null, y: -1n }).length, 16);
});

test('rejects invalid clustering configuration', () => {
  const definition = schema('long');
  const invalidOrder = { strategy: 'morton', columns: ['value'] };
  assert.throws(() => compactionOrder(definition, spec, invalidOrder), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => compactionOrder(definition, spec, {
    strategy: 'z-order',
    columns: [],
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => compactionOrder(definition, spec, {
    strategy: 'z-order',
    columns: ['missing'],
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => compactionOrder(definition, spec, {
    strategy: 'z-order',
    columns: ['value', 'value'],
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => compactionOrder(schema('file'), spec, {
    strategy: 'z-order',
    columns: ['value'],
  }), { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => compactionOrder(definition, {
    'spec-id': 1,
    fields: [{
      'source-id': 1,
      'field-id': 1000,
      name: 'value',
      transform: 'identity',
    }],
  }, { strategy: 'z-order', columns: ['value'] }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});
