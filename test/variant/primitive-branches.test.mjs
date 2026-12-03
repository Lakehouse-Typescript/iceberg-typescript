import assert from 'node:assert/strict';
import test from 'node:test';
import {
  encodeShreddedVariantPrimitive,
  encodeVariantScalar,
  integerBytes,
} from '../../dist/variant/primitive.js';

test('validates Variant integer, decimal, float, and scalar inputs', () => {
  assert.throws(
    () => integerBytes(3, 1.5, 1),
    /Invalid shredded Variant integer/,
  );
  assert.throws(
    () => integerBytes(3, '1', 1),
    /Invalid shredded Variant integer/,
  );
  assert.equal(integerBytes(3, 1n, 1).byteLength, 2);

  assert.throws(() => encodeVariantScalar({
    type: 'decimal',
    unscaled: 1,
    scale: 0,
  }), /unscaled bigint/);
  assert.throws(() => encodeVariantScalar({
    type: 'decimal',
    unscaled: 1n,
    scale: -1,
  }), /Invalid Variant decimal scale/);
  assert.throws(() => encodeVariantScalar({
    type: 'decimal',
    unscaled: 10n ** 38n,
    scale: 0,
  }), /precision exceeds/);
  assert.throws(() => encodeVariantScalar({ type: 'float', value: '1' }),
    /floats require a number/);
  assert.throws(() => encodeVariantScalar({ type: 'unknown' }),
    /Unsupported Variant scalar type/);
});

test('encodes shredded decimal, time, timestamp, and integer annotations', () => {
  for (const physical of ['INT32', 'INT64', 'BYTE_ARRAY']) {
    const bytes = encodeShreddedVariantPrimitive({
      type: physical,
      logical_type: { type: 'DECIMAL', scale: 2, precision: 10 },
    }, physical === 'BYTE_ARRAY' ? Uint8Array.of(1) : 123n);
    assert.ok(bytes.length > 2);
  }
  assert.ok(encodeShreddedVariantPrimitive({
    type: 'INT32',
    converted_type: 'DECIMAL',
    scale: 2,
    precision: 10,
  }, 123n).length > 2);
  assert.throws(() => encodeShreddedVariantPrimitive({
    type: 'INT32',
    logical_type: { type: 'DECIMAL', precision: 10 },
  }, 123n), /Invalid Variant decimal scale/);
  assert.throws(() => encodeShreddedVariantPrimitive({
    type: 'INT64',
    logical_type: {
      type: 'TIME',
      isAdjustedToUTC: true,
      unit: 'MICROS',
    },
  }, 1n), /Invalid shredded Variant time annotation/);
  assert.throws(() => encodeShreddedVariantPrimitive({
    type: 'INT64',
    logical_type: {
      type: 'TIME',
      isAdjustedToUTC: false,
      unit: 'NANOS',
    },
  }, 1n), /Invalid shredded Variant time annotation/);
  assert.throws(() => encodeShreddedVariantPrimitive({
    type: 'INT64',
    logical_type: {
      type: 'TIMESTAMP',
      isAdjustedToUTC: true,
      unit: 'MILLIS',
    },
  }, 1n), /Invalid shredded Variant timestamp unit/);
  assert.throws(() => encodeShreddedVariantPrimitive({
    type: 'INT32',
    logical_type: { type: 'INTEGER', isSigned: false, bitWidth: 32 },
  }, 1), /integers must be signed/);
  assert.throws(() => encodeShreddedVariantPrimitive({
    type: 'INT32',
    logical_type: { type: 'INTEGER', isSigned: true, bitWidth: 24 },
  }, 1), /Invalid shredded Variant integer width/);
  assert.ok(encodeShreddedVariantPrimitive({
    type: 'INT32',
    converted_type: 'INT_32',
  }, 1).length > 1);
  assert.ok(encodeShreddedVariantPrimitive({
    type: 'INT64',
    converted_type: 'INT_64',
  }, 1n).length > 1);
});

test('validates physical shredded values and rejects unsupported annotations', () => {
  assert.throws(() => encodeShreddedVariantPrimitive({ type: 'BOOLEAN' }, 1),
    /Invalid shredded Variant boolean/);
  assert.throws(() => encodeShreddedVariantPrimitive({ type: 'FLOAT' }, '1'),
    /Invalid shredded Variant floating-point value/);
  assert.throws(() => encodeShreddedVariantPrimitive({
    type: 'BYTE_ARRAY',
    logical_type: { type: 'STRING' },
  }, 1), /Invalid shredded Variant string/);

  assert.throws(() => encodeShreddedVariantPrimitive({
    type: 'INT96',
    logical_type: { type: 'LIST' },
  }, 1), /Unsupported shredded Variant type LIST/);
  assert.throws(() => encodeShreddedVariantPrimitive({
    type: 'INT96',
    converted_type: 'INTERVAL',
  }, 1), /Unsupported shredded Variant type INTERVAL/);
  assert.throws(() => encodeShreddedVariantPrimitive({ type: 'INT96' }, 1),
    /Unsupported shredded Variant type INT96/);
});
