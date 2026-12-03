import assert from 'node:assert/strict';
import test from 'node:test';
import { signedBytes } from '../../dist/values/index.js';
import {
  castVariant,
  extractVariant,
  normalizedVariantPath,
  readVariantPrimitive,
  variantCastIsTotal,
  variantType,
  VariantType,
} from '../../dist/variant/values.js';
import { encodeVariant } from '../../dist/entrypoints/variant.js';

const raw = (type, payload = []) =>
  Uint8Array.from([type << 2, ...payload]);

const integer = (type, value, width) => raw(
  type, [...signedBytes(BigInt(value), width).reverse()],
);

const decimal = (type, value, width, scale) => raw(
  type, [scale, ...signedBytes(BigInt(value), width).reverse()],
);

const assertInvalidPrimitive = (value) => {
  assert.equal(readVariantPrimitive(value), undefined);
};

test('reads malformed and non-numeric primitive payloads safely', () => {
  assert.throws(() => variantType(new Uint8Array()), {
    icebergCode: 'CORRUPT_DATA',
  });
  assertInvalidPrimitive(raw(VariantType.Int8));
  assertInvalidPrimitive(raw(VariantType.Int16, [0]));
  assertInvalidPrimitive(raw(VariantType.Int32, [0, 0, 0]));
  assertInvalidPrimitive(raw(VariantType.Int64, Array(7).fill(0)));
  assertInvalidPrimitive(raw(VariantType.Float, [0, 0, 0]));
  assertInvalidPrimitive(raw(VariantType.Double, Array(7).fill(0)));
  assertInvalidPrimitive(raw(VariantType.Decimal4, [0]));
  assertInvalidPrimitive(decimal(VariantType.Decimal4, 1, 4, 39));
  assertInvalidPrimitive(decimal(
    VariantType.Decimal4, 1_000_000_000n, 4, 0,
  ));

  assert.equal(readVariantPrimitive(raw(VariantType.True)), true);
  assert.equal(readVariantPrimitive(raw(VariantType.False)), false);
  assertInvalidPrimitive(raw(VariantType.True, [0]));
  assert.equal(readVariantPrimitive(Uint8Array.of(9, 111, 107)), 'ok');
  assertInvalidPrimitive(Uint8Array.of(13, 111, 107));

  const text = Buffer.from('雪');
  const longString = Buffer.alloc(4 + text.length);
  longString.writeUInt32LE(text.length);
  text.copy(longString, 4);
  assert.equal(
    readVariantPrimitive(raw(VariantType.String, [...longString])),
    '雪',
  );
  longString.writeUInt32LE(1);
  assertInvalidPrimitive(raw(VariantType.String, [...longString]));

  const binary = Buffer.from([2, 0, 0, 0, 10, 20]);
  assert.deepEqual(
    [...readVariantPrimitive(raw(VariantType.Binary, [...binary]))],
    [10, 20],
  );
  binary.writeUInt32LE(1);
  assertInvalidPrimitive(raw(VariantType.Binary, [...binary]));
  assertInvalidPrimitive(raw(VariantType.Uuid, Array(15).fill(0)));
});

test('covers variant path quoting and cast compatibility decisions', () => {
  assert.equal(
    normalizedVariantPath(['a\n', "'\\\u0000"]),
    "$['a\\n']['\\'\\\\\\u0000']");
  assert.equal(variantCastIsTotal(VariantType.Int8, 'int'), true);
  assert.equal(variantCastIsTotal(VariantType.Int8, 'long'), true);
  assert.equal(variantCastIsTotal(VariantType.Int64, 'int'), false);
  assert.equal(variantCastIsTotal(VariantType.Float, 'double'), true);
  assert.equal(variantCastIsTotal(VariantType.Float, 'int'), false);
});

test('casts variant scalar families and rejects incompatible payloads', () => {
  const day = 86_400_000_000n;
  const nanoDay = 86_400_000_000_000n;
  assert.equal(
    castVariant(integer(VariantType.Date, 1, 4), 'timestamp'),
    day,
  );
  assert.equal(
    castVariant(integer(VariantType.Date, 1, 4), 'timestamp_ns'),
    nanoDay,
  );
  assert.equal(
    castVariant(integer(VariantType.Timestamp, day, 8), 'date'),
    1,
  );
  assert.equal(
    castVariant(integer(VariantType.TimestampNanos, nanoDay, 8), 'date'),
    1,
  );
  assert.equal(
    castVariant(integer(VariantType.TimestampNanos, 1_500n, 8), 'timestamp'),
    1n,
  );
  assert.equal(
    castVariant(integer(VariantType.Timestamp, 2n, 8), 'timestamp_ns'),
    2_000n,
  );
  assert.equal(
    castVariant(integer(VariantType.Date, 2_147_483_647, 4), 'timestamp_ns'),
    null,
  );

  const time = integer(VariantType.Time, 42n, 8);
  assert.equal(castVariant(time, 'time'), 42n);
  const uuid = raw(VariantType.Uuid, Array.from({ length: 16 }, (_, i) => i));
  assert.equal(
    castVariant(uuid, 'uuid'),
    '00010203-0405-0607-0809-0a0b0c0d0e0f',
  );
  assert.equal(
    castVariant(raw(VariantType.Float, [0, 0, 192, 63]), 'double'),
    1.5,
  );

  const binary = raw(VariantType.Binary, [2, 0, 0, 0, 10, 20]);
  assert.deepEqual([...castVariant(binary, 'fixed[2]')], [10, 20]);
  assert.equal(castVariant(binary, 'fixed[3]'), null);
  assert.equal(
    castVariant(decimal(VariantType.Decimal4, 123, 4, 2), 'decimal(3,2)'),
    '1.23',
  );
  assert.equal(
    castVariant(decimal(VariantType.Decimal4, 123, 4, 2), 'decimal(3,1)'),
    null,
  );
  assert.equal(
    castVariant(decimal(VariantType.Decimal4, 123, 4, 2), 'decimal(2,2)'),
    null,
  );
  assert.equal(castVariant(raw(VariantType.Int32, [1]), 'long'), null);
});

test('extracts nested values from encoded variants', () => {
  const value = encodeVariant({ child: { count: 12n } });
  assert.equal(castVariant(integer(VariantType.Int8, -4, 1), 'int'), -4);
  assert.equal(extractVariant(value, ['child', 'count'], 'long'), 12n);
  assert.equal(extractVariant(value, ['missing'], 'long'), null);
  assert.equal(extractVariant(encodeVariant('text'), ['child'], 'long'), null);
  assert.equal(extractVariant(null, [], 'long'), null);
});
