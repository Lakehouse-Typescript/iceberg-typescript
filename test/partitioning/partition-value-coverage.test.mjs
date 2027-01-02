import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  applyTransform,
  bucketHash,
  isKnownTransform,
  murmur3,
  overflowedJavaIntTruncate,
  partitionKey,
  partitionParameter,
  partitionTypeMayWiden,
  partitionValueString,
  transformType,
} from '../../dist/values/partition.js';

test('formats partition keys and values across primitive types', () => {
  assert.equal(partitionKey({ value: -0 }), '[["number","-0"]]');
  assert.equal(partitionKey({ value: 3n }), '[["integer","3"]]');
  assert.equal(partitionKey({ value: Uint8Array.of(1, 2) }),
    '[["bytes","AQI="]]');
  assert.equal(partitionKey({ value: Number.NaN }),
    '[["number","NaN"]]');
  assert.equal(partitionKey({ value: 'text' }), '["text"]');

  assert.equal(partitionValueString('date', 'year', -1n), '1969');
  assert.equal(partitionValueString('date', 'year', -1971n), '-001');
  assert.equal(partitionValueString('date', 'month', -1n), '1969-12');
  assert.equal(partitionValueString('int', 'identity', null), 'null');
  assert.equal(partitionValueString('date', 'identity', 0), '1970-01-01');
  assert.equal(partitionValueString('timestamp', 'hour', 0n),
    '1970-01-01-00');
  assert.equal(partitionValueString('time', 'identity', '12:34:00'),
    '12:34');
  assert.equal(partitionValueString('time', 'identity', '12:34:56.1'),
    '12:34:56.100');
  assert.equal(partitionValueString('time', 'identity', '12:34:56.123456'),
    '12:34:56.123456');
  assert.equal(partitionValueString(
    'timestamptz_ns', 'identity', '1969-12-31T23:59:59.999999999Z',
  ), '1969-12-31T23:59:59.999999999+00:00');
  assert.equal(partitionValueString('binary', 'identity', Uint8Array.of(1, 2)),
    'AQI=');
  assert.equal(partitionValueString('fixed[2]', 'identity',
    Uint8Array.of(1, 2)), 'AQI=');
  assert.equal(partitionValueString('double', 'identity', 1e-10),
    '1.0E-10');
  assert.equal(partitionValueString('double', 'identity', 1e8), '1.0E8');
  assert.equal(partitionValueString('double', 'identity', 0), '0.0');
  assert.equal(partitionValueString('double', 'identity', 5), '5.0');
  assert.equal(partitionValueString('double', 'identity', -1.25), '-1.25');
  assert.equal(partitionValueString('double', 'identity', 2.5), '2.5');
  assert.equal(partitionValueString('float', 'identity', Math.fround(1.2)),
    '1.2');
  assert.equal(partitionValueString('float', 'identity', -0), '-0.0');
  assert.equal(
    partitionValueString('double', 'identity', Number.POSITIVE_INFINITY),
    'Infinity',
  );
  assert.equal(partitionValueString('double', 'identity', Number.NaN), 'NaN');
  assert.equal(partitionValueString('decimal(18,8)', 'identity', '0.00000012'),
    '1.2E-7');
  assert.equal(partitionValueString('decimal(18,8)', 'identity', '-0.00000012'),
    '-1.2E-7');
  assert.equal(
    partitionValueString('decimal(18,8)', 'identity', '0.0000001'),
    '1.0E-7',
  );
  assert.equal(
    partitionValueString('decimal(18,8)', 'identity', '0.00000001'),
    '1E-8',
  );
  assert.equal(partitionValueString('decimal(18,2)', 'identity', '123.45'),
    '123.45');
  assert.equal(partitionValueString('int', 'identity', 10), '10');
  assert.throws(() => partitionValueString('float', 'identity', '1.25'),
    { icebergCode: 'INVALID_ARGUMENT' });
});

test('formats binary powers at Java floating-point boundaries', () => {
  assert.equal(partitionValueString('float', 'identity', 2 ** -96),
    '1.2621775E-29');
  assert.equal(partitionValueString('float', 'identity', -(2 ** 87)),
    '-1.5474251E26');
  assert.equal(partitionValueString('double', 'identity', 2 ** -1017),
    '7.120236347223045E-307');
  assert.equal(partitionValueString('double', 'identity', -(2 ** -958)),
    '-4.1045368012983762E-289');
  assert.equal(partitionValueString('float', 'identity', 1.2), '1.2');
});

test('parses, types, and validates supported partition transforms', () => {
  assert.deepEqual(partitionParameter('bucket[8]'), {
    kind: 'bucket', width: 8,
  });
  assert.deepEqual(partitionParameter('truncate[3]'), {
    kind: 'truncate', width: 3,
  });
  assert.deepEqual(partitionParameter('year'), { kind: 'year' });
  assert.equal(partitionParameter('unknown'), undefined);
  assert.equal(partitionParameter('bucket[x]'), undefined);
  assert.equal(isKnownTransform('identity'), true);
  assert.equal(isKnownTransform('unknown'), false);
  assert.throws(() => partitionParameter('bucket[0]'),
    { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => partitionParameter('bucket[2147483648]'),
    { icebergCode: 'INVALID_ARGUMENT' });

  assert.equal(transformType('identity', 'boolean'), 'boolean');
  assert.equal(transformType('identity', 'decimal(9,2)'), 'decimal(9,2)');
  assert.equal(transformType('identity', 'fixed[4]'), 'fixed[4]');
  assert.equal(transformType('void', 'string'), 'string');
  assert.equal(transformType('truncate[2]', 'binary'), 'binary');
  assert.equal(transformType('bucket[8]', 'date'), 'int');
  assert.equal(transformType('bucket[8]', 'decimal(9,2)'), 'int');
  assert.equal(transformType('bucket[8]', 'fixed[4]'), 'int');
  assert.equal(transformType('void', { type: 'struct', fields: [] }), 'int');
  assert.throws(() => transformType('identity', 'file'),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => transformType('identity', 'geography'),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => transformType('truncate[2]', 'uuid'),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => transformType('day', 'string'),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => transformType('year', 'string'),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => transformType('bucket[8]', 'boolean'),
    { icebergCode: 'UNSUPPORTED_FEATURE' });

  assert.equal(partitionTypeMayWiden('identity', 'int'), true);
  assert.equal(partitionTypeMayWiden('truncate[2]', 'float'), true);
  assert.equal(partitionTypeMayWiden('identity', 'unknown'), true);
  assert.equal(partitionTypeMayWiden('truncate[2]', 'decimal(9,2)'), true);
  assert.equal(partitionTypeMayWiden('bucket[8]', 'int'), false);
  assert.equal(overflowedJavaIntTruncate(2_147_483_646, 2_147_483_647),
    -2_147_483_647);
  assert.equal(overflowedJavaIntTruncate(2_147_483_647, 2_147_483_647),
    undefined);
});

test('truncates by code point and validates the entire string', () => {
  const truncate = (value) => applyTransform('truncate[2]', 'string', value);
  assert.equal(truncate(''), '');
  assert.equal(truncate('🧊'), '🧊');
  assert.equal(truncate('🧊🗻'), '🧊🗻');
  assert.equal(truncate('a🧊' + 'x'.repeat(65_536)), 'a🧊');
  assert.equal(truncate('e\u0301x'), 'e\u0301');
  assert.throws(() => truncate('abc\ud800'),
    { icebergCode: 'INVALID_ARGUMENT' });
});

test('binary truncation owns its prefix even for a Buffer view', () => {
  const page = Buffer.alloc(65_536, 7);
  const view = page.subarray(100, 104);
  view[0] = 12;
  const prefix = applyTransform('truncate[2]', 'binary', view);
  const full = applyTransform('truncate[8]', 'binary', view);
  view.fill(0);
  assert.deepEqual(prefix, Buffer.from([12, 7]));
  assert.deepEqual(full, Buffer.from([12, 7, 7, 7]));
  assert.notEqual(prefix.buffer, page.buffer);
  prefix[1] = 99;
  assert.equal(view[1], 0);
});

test('string buckets match UTF-8 bytes across word and length boundaries', () => {
  for (let length = 0; length <= 65; length++) {
    const key = 'a\0Z\x7f9'.repeat(13).slice(0, length);
    for (const value of [key, key + 'é', '🧊' + key]) {
      assert.equal(bucketHash('string', value), murmur3(Buffer.from(value)));
    }
  }
  assert.throws(() => bucketHash('string', 'abc\ud800'),
    { icebergCode: 'INVALID_ARGUMENT' });
});

test('bucket hashes match Iceberg vectors and signed little-endian longs', () => {
  assert.equal(bucketHash('int', 34), 2017239379);
  assert.equal(bucketHash('date', '2017-11-16'), -653330422);
  assert.equal(bucketHash('time', '22:31:08'), -662762989);
  assert.equal(bucketHash('string', 'iceberg'), 1210000089);
  assert.equal(bucketHash('binary', Buffer.of(0, 1, 2, 3)), -188683207);
  assert.equal(bucketHash('timestamp_ns', -1n), bucketHash('long', -1n));
  assert.equal(bucketHash('timestamp_ns', -1001n), bucketHash('long', -2n));

  const bytes = Buffer.alloc(8);
  for (const n of [
    -(1n << 63n), -(1n << 53n) - 1n, -4294967297n, -2147483648n, -1n,
    0n, 1n, 2147483647n, 2147483648n, 4294967295n, 4294967296n,
    (1n << 53n) + 1n, (1n << 63n) - 1n,
  ]) {
    bytes.writeBigInt64LE(n);
    const expected = murmur3(bytes);
    assert.equal(bucketHash('long', n), expected);
    if (n === BigInt.asIntN(32, n)) {
      assert.equal(bucketHash('int', Number(n)), expected);
      assert.equal(bucketHash('date', Number(n)), expected);
    }
  }
  for (const [type, value] of [
    ['int', 2147483648], ['long', 1n << 63n], ['time', -1n],
    ['decimal(3,2)', '10.00'], ['uuid', 'bad'],
  ]) {
    assert.throws(() => bucketHash(type, value),
      { icebergCode: 'INVALID_ARGUMENT' });
  }
});

test('applies supported transforms and rejects unsupported value types', () => {
  assert.equal(applyTransform('identity', 'int', null), null);
  assert.equal(applyTransform('identity', 'int', 8), 8);
  const uuid = 'ab34cd56-ef78-11ee-99b4-0242ac120002';
  assert.equal(applyTransform('identity', 'uuid', uuid.toUpperCase()), uuid);
  assert.throws(() => applyTransform('identity', 'uuid', uuid.slice(1)),
    { icebergCode: 'INVALID_ARGUMENT' });
  assert.equal(
    applyTransform('void', { type: 'struct', fields: [] }, {}),
    null,
  );
  assert.equal(applyTransform('bucket[8]', 'string', 'iceberg'),
    bucketHash('string', 'iceberg') % 8);
  assert.equal(applyTransform('truncate[3]', 'string', 'iceberg'), 'ice');
  assert.deepEqual(applyTransform('truncate[2]', 'binary',
    Uint8Array.of(1, 2, 3)), Uint8Array.of(1, 2));
  assert.equal(applyTransform('truncate[3]', 'int', -23), -24);
  assert.equal(applyTransform('truncate[3]', 'long', -23n), -24n);
  assert.equal(applyTransform('truncate[2]', 'decimal(9,2)', '-1.23'),
    '-1.24');
  assert.equal(applyTransform('year', 'date', '1969-12-31'), -1);
  assert.equal(applyTransform('month', 'date', '1969-12-31'), -1);
  assert.equal(applyTransform('day', 'date', '1969-12-31'), -1);
  assert.equal(applyTransform('day', 'timestamp', '1970-01-02T00:00:00'), 1);
  assert.equal(applyTransform('hour', 'timestamp', '1969-12-31T23:00:00'), -1);
  assert.equal(applyTransform(
    'hour', 'timestamp_ns', '1969-12-31T23:00:00.000000000',
  ), -1);
  assert.equal(
    bucketHash('timestamp_ns', '2017-11-16T22:31:08'), -2047944441,
  );
  assert.equal(
    bucketHash('timestamp_ns', '2017-11-16T22:31:08.000001001'),
    -1207196810,
  );
  assert.equal(
    bucketHash('timestamptz_ns', '2017-11-16T14:31:08-08:00'),
    -2047944441,
  );
  assert.equal(
    bucketHash('timestamptz_ns', '2017-11-16T14:31:08.000001001-08:00'),
    -1207196810,
  );
  assert.equal(typeof bucketHash('timestamp_ns', -1n), 'number');
  assert.equal(typeof bucketHash(
    'uuid', '00000000-0000-0000-0000-000000000001',
  ), 'number');
  assert.equal(typeof bucketHash('binary', Uint8Array.of(1, 2)), 'number');
  assert.equal(typeof bucketHash('fixed[2]', Uint8Array.of(1, 2)), 'number');
  assert.equal(typeof bucketHash('decimal(9,2)', '1.23'), 'number');
  assert.throws(() => bucketHash('boolean', true),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => bucketHash('double', 1.25),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => applyTransform('unknown', 'int', 1),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => applyTransform('identity', { type: 'struct', fields: [] },
    {}), { icebergCode: 'UNSUPPORTED_FEATURE' });
});
