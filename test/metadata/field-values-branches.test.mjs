import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  defaultPromotion,
  jsonDefault,
  missingValue,
  readBinaryDefault,
  validateLegacyWriteSchemas,
  validateSchemaVersion,
  validateWriteTypes,
  valueForWrite,
} from '../../dist/metadata/schema/field-values.js';

const schema = (...fields) => ({
  type: 'struct',
  'schema-id': 0,
  fields,
});
const field = (id, name, type, required = false, defaults = {}) => ({
  id, name, type, required, ...defaults,
});
const writeExpression = (value) => ({
  type: 'literal',
  value,
});

test('validates schema and write format gates', () => {
  assert.throws(
    () => validateSchemaVersion(schema(field(1, 'payload', 'file')), 3),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  assert.throws(
    () => validateSchemaVersion({
      ...schema(field(1, 'id', 'int', true)),
      'identifier-field-ids': [1],
    }, 4),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  assert.throws(
    () => validateSchemaVersion(schema(field(1, 'value', 'variant')), 2),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  assert.throws(
    () => validateSchemaVersion(schema(field(
      1, 'value', 'int', true, { 'initial-default': null },
    )), 4),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.throws(
    () => validateSchemaVersion(schema(field(
      1, 'value', 'file', false, {
        'write-default': writeExpression(1),
      },
    )), 4),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.throws(
    () => validateSchemaVersion(schema(field(
      1, 'record', {
        type: 'struct',
        fields: [{ id: 2, name: 'inner', type: 'string', required: false }],
      },
      false,
      { 'write-default': { 2: 'not-empty' } },
    )), 4),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.throws(
    () => validateWriteTypes(
      schema(field(1, 'amount', 'decimal(9,-2)')),
      2,
    ),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  assert.doesNotThrow(() => validateWriteTypes(
    schema(field(1, 'amount', 'decimal(9,2)')),
    2,
  ));
  assert.doesNotThrow(() => validateLegacyWriteSchemas({
    'format-version': 3,
  }));
  assert.throws(() => validateLegacyWriteSchemas({
    'format-version': 2,
    'current-schema-id': 0,
    schemas: [schema(field(1, 'value', 'variant'))],
  }), { icebergCode: 'UNSUPPORTED_FEATURE' });
});

test('reads binary defaults from every supported representation', () => {
  assert.deepEqual(readBinaryDefault('0aFF'), Buffer.from([10, 255]));
  assert.deepEqual(
    readBinaryDefault(Uint8Array.of(1, 2), 2),
    Uint8Array.of(1, 2),
  );
  assert.deepEqual(readBinaryDefault({ 0: 3, 1: 4 }), Uint8Array.of(3, 4));
  const nullPrototype = Object.assign(Object.create(null), { 0: 5 });
  assert.deepEqual(readBinaryDefault(nullPrototype), Uint8Array.of(5));
  assert.throws(() => readBinaryDefault('0g'), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => readBinaryDefault(Object.create({ 0: 1 })), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => readBinaryDefault({ 1: 1 }), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => readBinaryDefault({ 0: 256 }), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => readBinaryDefault('01', 2), {
    icebergCode: 'INVALID_METADATA',
  });
});

test('applies recursive collection defaults and validates their shape', () => {
  const record = {
    type: 'struct',
    fields: [{ id: 2, name: 'label', type: 'string', required: false }],
  };
  assert.deepEqual(jsonDefault(record, {}, 'expression literal'), {
    label: null,
  });
  assert.deepEqual(jsonDefault(record, { 2: 'present' }), {
    label: 'present',
  });
  assert.throws(() => jsonDefault({
    type: 'struct',
    fields: [{ id: 2, name: 'id', type: 'int', required: true }],
  }, {}, 'expression literal'), { icebergCode: 'INVALID_METADATA' });

  const list = {
    type: 'list',
    element: 'int',
    'element-required': true,
  };
  assert.deepEqual(jsonDefault(list, [1, 2]), [1, 2]);
  assert.throws(() => jsonDefault(list, '1'), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => jsonDefault(list, [null]), {
    icebergCode: 'INVALID_METADATA',
  });

  const map = {
    type: 'map',
    key: 'int',
    value: 'string',
    'value-required': true,
  };
  assert.deepEqual(jsonDefault(map, {
    keys: [1, 2],
    values: ['one', 'two'],
  }), new Map([[1, 'one'], [2, 'two']]));
  assert.throws(() => jsonDefault(map, { keys: [1], values: [] }), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => jsonDefault(map, { keys: [1, 1], values: ['a', 'b'] }), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => jsonDefault(map, { keys: [1], values: [null] }), {
    icebergCode: 'INVALID_METADATA',
  });
});

test(
  'evaluates typed write expressions and promotes literal values',
  () => {
    const apply = {
      type: 'apply',
      function: { catalog: 'sql_functions', identifier: ['example'] },
      arguments: [],
    };
    assert.equal(jsonDefault('int', apply, 'write-default', true), apply);
    assert.equal(jsonDefault('int', apply, 'write-default', false,
      () => 9), 9);
    assert.throws(() => jsonDefault('int', apply, 'write-default'), {
      icebergCode: 'UNSUPPORTED_FEATURE',
    });
    assert.throws(() => jsonDefault('int', {
      type: 'reference', id: 1,
    }, 'write-default'), { icebergCode: 'INVALID_METADATA' });
  assert.equal(jsonDefault('int', {
    type: 'literal', value: 3,
  }, 'write-default'), 3);
    assert.equal(jsonDefault('long', {
      type: 'literal', value: 2, 'data-type': 'int',
    }, 'write-default'), 2n);
    assert.equal(jsonDefault('long', {
      type: 'literal', value: 2, 'data-type': 'long',
    }, 'write-default'), 2n);
    assert.equal(jsonDefault('timestamp', {
      type: 'literal', value: '1970-01-02', 'data-type': 'date',
    }, 'write-default'), 86_400_000_000n);
    assert.equal(defaultPromotion('int', 'long')(3), 3n);
  assert.equal(defaultPromotion('int', 'long')(null), null);
    assert.equal(defaultPromotion('date', 'timestamp_ns')(null), null);
    assert.throws(() => defaultPromotion('string', 'int'), {
      icebergCode: 'INVALID_METADATA',
    });
    assert.throws(() => jsonDefault('double', 'not-a-number'), {
      icebergCode: 'INVALID_METADATA',
    });
  },
);

test('uses identities and nested write defaults for missing fields', () => {
  const value = field(1, 'value', 'int', false, { 'initial-default': 4 });
  assert.equal(missingValue(value, { identity: new Map([[1, 7]]) }), 7);
  assert.equal(missingValue(value, { identity: new Map([[1, null]]) }), null);
  assert.equal(missingValue(value, { identity: new Map() }), 4);

  const nested = field(2, 'label', 'string', false, { 'write-default': 'x' });
  assert.equal(valueForWrite({}, [nested]), 'x');
  assert.equal(valueForWrite({ label: 'present' }, [nested]), 'present');
  assert.equal(valueForWrite({ record: null }, [
    field(3, 'record', { type: 'struct', fields: [] }), nested,
  ]), null);
});
