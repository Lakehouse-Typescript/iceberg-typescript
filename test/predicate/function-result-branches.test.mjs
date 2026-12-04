import assert from 'node:assert/strict';
import { test } from 'node:test';
import { functionResult } from
  '../../dist/predicate/expression/function-result.js';
import { parseFunctionType } from
  '../../dist/function-metadata/parse.js';
import { encodeVariant } from '../../dist/variant/index.js';

test('function results reuse nested Iceberg type hints', () => {
  const declared = {
    type: 'struct',
    fields: [
      { name: 'labels', type: { type: 'list', element: 'string' } },
      {
        name: 'attributes',
        type: { type: 'map', key: 'string', value: 'long' },
      },
      {
        name: 'details',
        type: {
          type: 'struct',
          fields: [{ name: 'score', type: 'int' }],
        },
      },
    ],
  };
  const hint = {
    type: 'struct',
    fields: [
      {
        id: 10,
        name: 'labels',
        required: true,
        type: {
          type: 'list',
          'element-id': 11,
          'element-required': true,
          element: 'string',
        },
      },
      {
        id: 20,
        name: 'attributes',
        required: true,
        type: {
          type: 'map',
          'key-id': 21,
          'value-id': 22,
          'value-required': true,
          key: 'string',
          value: 'long',
        },
      },
      {
        id: 30,
        name: 'details',
        required: true,
        type: {
          type: 'struct',
          fields: [{ id: 31, name: 'score', required: true, type: 'int' }],
        },
      },
    ],
  };
  const result = functionResult(declared, hint);

  assert.deepEqual(result.type, hint);
  assert.deepEqual(result.value({
    labels: ['north'],
    attributes: new Map([['size', 4]]),
    details: { score: 7 },
  }), {
    labels: ['north'],
    attributes: new Map([['size', 4n]]),
    details: { score: 7 },
  });
  assert.throws(() => result.value({ labels: null }), /Null required/);
  assert.throws(
    () => result.value({ labels: ['north'], attributes: { size: null } }),
    /Null required/,
  );
});

test('function results assign nested ids and normalize object containers', () => {
  const result = functionResult({
    type: 'struct',
    fields: [
      { name: 'labels', type: { type: 'list', element: 'string' } },
      {
        name: 'attributes',
        type: { type: 'map', key: 'string', value: 'long' },
      },
      {
        name: 'details',
        type: {
          type: 'struct',
          fields: [{ name: 'score', type: 'int' }],
        },
      },
    ],
  });

  assert.deepEqual(result.type, {
    type: 'struct',
    fields: [
      {
        id: 1,
        name: 'labels',
        required: false,
        type: {
          type: 'list',
          'element-id': 2,
          'element-required': false,
          element: 'string',
        },
      },
      {
        id: 3,
        name: 'attributes',
        required: false,
        type: {
          type: 'map',
          'key-id': 4,
          'value-id': 5,
          'value-required': false,
          key: 'string',
          value: 'long',
        },
      },
      {
        id: 6,
        name: 'details',
        required: false,
        type: {
          type: 'struct',
          fields: [{ id: 7, name: 'score', required: false, type: 'int' }],
        },
      },
    ],
  });
  assert.deepEqual(result.value({
    labels: ['south'],
    attributes: { width: 3 },
    details: {},
  }), {
    labels: ['south'],
    attributes: new Map([['width', 3n]]),
    details: { score: null },
  });
  assert.equal(result.value(null), null);

  const fallbackHint = {
    type: 'struct',
    fields: [
      { id: 50, name: 'labels', type: 'string' },
      { id: 60, name: 'attributes', type: 'string' },
      { id: 70, name: 'details', type: 'string' },
    ],
  };
  const fallback = functionResult({
    type: 'list', element: 'int',
  }, fallbackHint);
  assert.deepEqual(fallback.type, {
    type: 'list',
    'element-id': 1,
    'element-required': false,
    element: 'int',
  });
  assert.throws(() => fallback.value('not a list'), /array/);

  const primitiveHint = functionResult({
    type: 'list', element: 'int',
  }, 'string');
  assert.equal(primitiveHint.type['element-id'], 1);
});

test('function results convert variants and validate nested values', () => {
  assert.throws(() => functionResult('file'), /Invalid function type/);

  const variant = functionResult('variant').value(
    encodeVariant({ city: 'Berlin' }),
  );
  assert.ok(variant.metadata instanceof Uint8Array);
  assert.ok(variant.value instanceof Uint8Array);

  const map = functionResult({ type: 'map', key: 'double', value: 'string' });
  const ordered = map.value([[-0, 'negative zero']]);
  assert.ok(Array.isArray(ordered));
  assert.ok(Object.is(ordered[0][0], -0));
  assert.throws(() => map.value(new Map([[null, 'invalid']])), /Null required/);

  assert.throws(() => functionResult({
    type: 'struct',
    fields: [{ name: 'payload', type: 'int' }],
  }).value([]), /struct/);
  assert.throws(() => functionResult({
    type: 'struct',
    fields: [{ name: 'payload', type: 'int' }],
  }, {
    type: 'struct',
    fields: [{ id: 1, name: 'payload', required: true, type: 'int' }],
  }).value({}), /Null required/);
});

test('function type parsing canonicalizes supported nested types', () => {
  assert.equal(parseFunctionType('DECIMAL(9, 2)'), 'decimal(9, 2)');
  assert.throws(
    () => parseFunctionType('decimal(39, 0)'),
    /Invalid function type/,
  );
  assert.equal(parseFunctionType('FIXED[ 4 ]'), 'fixed[4]');
  assert.equal(
    parseFunctionType('GEOMETRY (EPSG:3857)'),
    'geometry(EPSG:3857)',
  );
  assert.equal(
    parseFunctionType('GEOGRAPHY (EPSG:4326, VINCENTY)'),
    'geography(EPSG:4326, vincenty)',
  );
  assert.throws(
    () => parseFunctionType({ type: 'unexpected' }),
    /Invalid nested function type/,
  );
  assert.throws(() => parseFunctionType({
    type: 'struct',
    fields: [
      { name: 'duplicate', type: 'int' },
      { name: 'duplicate', type: 'string' },
    ],
  }), /duplicate function struct field/);
});
