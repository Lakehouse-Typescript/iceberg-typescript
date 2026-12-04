import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  compareValues,
  decodeMetricBound,
  decodeMetricBounds,
  decodeSingleValue,
  encodeSingleValue,
  hasBounds,
  isFloatingBound,
} from '../../dist/metrics/bounds-values.js';

test('covers bound comparison and fallback validation branches', () => {
  assert.throws(
    () => compareValues('int', 1, '1'),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(
    () => compareValues('double', 1, '1'),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(
    () => compareValues('boolean', 1, true),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.equal(compareValues('double', 1, Number.NaN), -1);
  assert.throws(
    () => compareValues('geometry', 1, 2),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  assert.throws(
    () => encodeSingleValue('geometry', 1),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );

  assert.deepEqual(
    decodeMetricBounds('uuid', Buffer.alloc(16, 1), Buffer.alloc(16, 2)),
    [undefined, undefined],
  );
});

test('compares and encodes primitive and logical bounds', () => {
  assert.equal(compareValues('boolean', false, true), -1);
  assert.equal(compareValues('int', 4, 4), 0);
  assert.equal(compareValues('int', 4, 5), -1);
  assert.equal(compareValues('long', 5n, 4n), 1);
  assert.equal(compareValues('long', 4, 5n), -1);
  assert.equal(compareValues('long', 5n, 4), 1);
  assert.equal(compareValues('binary', Uint8Array.of(1), Uint8Array.of(2)), -1);
  assert.equal(compareValues('string', 'same', 'same'), 0);
  assert.equal(compareValues('string', 'a', 'b'), -1);
  assert.equal(compareValues('string', 'b', 'a'), 1);
  assert.equal(compareValues('string', '\uE000', '😀'), -1);
  assert.equal(compareValues('string', '😀', '\uE000'), 1);
  assert.equal(compareValues(
    'uuid',
    '00000000-0000-0000-0000-000000000001',
    '00000000-0000-0000-0000-000000000002',
  ), -1);
  assert.equal(compareValues('float', 2, 1), 1);
  assert.equal(compareValues('double', 1, 1), 0);
  assert.equal(compareValues('double', Number.NaN, 1), 1);
  assert.equal(compareValues('double', -0, 0), -1);
  assert.equal(compareValues('double', 0, -0), 1);
  assert.equal(compareValues('double', 1, 2), -1);
  assert.equal(
    compareValues('fixed[2]', Uint8Array.of(1, 2), Uint8Array.of(1, 3)),
    -1,
  );
  assert.equal(compareValues('decimal(9,2)', '1.20', '1.21'), -1);
  assert.equal(compareValues('decimal(9,2)', '1.20', '1.20'), 0);
  assert.equal(compareValues('decimal(9,2)', '1.21', '1.20'), 1);

  const uuid = '00000000-0000-0000-0000-000000000001';
  const inputs = [
    ['boolean', true],
    ['string', 'bound'],
    ['uuid', uuid],
    ['binary', Uint8Array.of(1, 2)],
    ['int', 1],
    ['date', 1],
    ['float', 1],
    ['double', 1],
    ['long', 1n],
    ['time', 1n],
    ['timestamp', 1n],
    ['timestamptz', 1n],
    ['timestamp_ns', 1n],
    ['timestamptz_ns', 1n],
    ['fixed[2]', Uint8Array.of(1, 2)],
    ['decimal(9,2)', '1.20'],
  ];
  for (const [type, value] of inputs) {
    assert.ok(encodeSingleValue(type, value).length > 0, type);
  }
  assert.deepEqual(encodeSingleValue('boolean', false), Uint8Array.of(0));
  assert.equal(hasBounds('int'), true);
  assert.equal(hasBounds('fixed[4]'), true);
  assert.equal(hasBounds('decimal(9,2)'), true);
  assert.equal(hasBounds('geometry'), false);
  assert.equal(isFloatingBound('float'), true);
  assert.equal(isFloatingBound('double'), true);
  assert.equal(isFloatingBound('long'), false);
});

test('decodes metric bounds across widths and handles fallback values', () => {
  const intBytes = Buffer.alloc(4);
  intBytes.writeInt32LE(12);
  const floatBytes = Buffer.alloc(4);
  floatBytes.writeFloatLE(1.5);
  const longBytes = Buffer.alloc(8);
  longBytes.writeBigInt64LE(12n);
  const doubleBytes = Buffer.alloc(8);
  doubleBytes.writeDoubleLE(1.25);
  const uuid = '00000000-0000-0000-0000-000000000001';
  const uuidBytes = encodeSingleValue('uuid', uuid);

  assert.equal(decodeSingleValue('boolean', Uint8Array.of(0)), false);
  assert.equal(decodeSingleValue('boolean', Uint8Array.of(1)), true);
  assert.equal(decodeSingleValue('binary', Uint8Array.of(1, 2)).length, 2);
  assert.equal(decodeSingleValue('string', Buffer.from('bound')), 'bound');
  assert.equal(decodeSingleValue('uuid', uuidBytes), uuid);
  assert.equal(decodeSingleValue('int', intBytes), 12);
  assert.equal(decodeSingleValue('date', intBytes), 12);
  assert.equal(decodeSingleValue('long', intBytes), 12n);
  assert.equal(decodeSingleValue('float', floatBytes), 1.5);
  assert.equal(decodeSingleValue('timestamp', intBytes), 12n * 86_400_000_000n);
  assert.equal(
    decodeSingleValue('timestamp_ns', intBytes),
    12n * 86_400_000_000_000n,
  );
  assert.equal(decodeSingleValue('double', doubleBytes), 1.25);
  assert.equal(decodeSingleValue('long', longBytes), 12n);
  assert.equal(decodeSingleValue('time', longBytes), 12n);
  assert.equal(decodeSingleValue('timestamp', longBytes), 12n);
  assert.deepEqual(
    decodeSingleValue('fixed[2]', Uint8Array.of(1, 2)),
    Uint8Array.of(1, 2),
  );
  const decimalBytes = encodeSingleValue('decimal(9,2)', '1.20');
  assert.equal(decodeSingleValue('decimal(9,2)', decimalBytes), '1.20');
  assert.throws(() => decodeSingleValue('int', longBytes), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => decodeSingleValue('fixed[2]', Uint8Array.of(1)), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => decodeSingleValue('geometry', intBytes), {
    icebergCode: 'CORRUPT_DATA',
  });

  assert.equal(decodeMetricBound('int', intBytes), 12);
  assert.equal(decodeMetricBound('int', null), undefined);
  const nanBytes = Buffer.alloc(8);
  nanBytes.writeDoubleLE(Number.NaN);
  assert.equal(decodeMetricBound('double', nanBytes), undefined);
  assert.deepEqual(decodeMetricBounds('int', intBytes, intBytes), [12, 12]);
  assert.deepEqual(
    decodeMetricBounds('uuid', uuidBytes, uuidBytes),
    [uuid, uuid],
  );
});
