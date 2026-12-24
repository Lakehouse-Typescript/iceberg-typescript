import assert from 'node:assert/strict';
import { test } from 'node:test';
import { truncateBound } from '../../dist/metrics/truncation.js';
import { partitionSourceBounds } from '../../dist/metrics/partition-bounds.js';

test('truncates large string bounds without collecting every character', () => {
  const bytes = Buffer.alloc(8_000_000, 0x61);
  assert.equal(truncateBound('string', bytes, { truncate: 16 }, false)
    .toString(), 'a'.repeat(16));
  assert.equal(truncateBound('string', bytes, { truncate: 16 }, true)
    .toString(), 'a'.repeat(15) + 'b');
});

test('keeps Unicode bounds valid when the final code point overflows', () => {
  const max = '\u{10ffff}';
  for (const [value, width, lower, upper] of [
    ['😀xy', 1, '😀', '😁'],
    ['\ud7ffx', 1, '\ud7ff', '\ue000'],
    ['a' + max + 'x', 2, 'a' + max, 'b'],
    [max + 'x', 1, max, null],
    ['😀', 1, '😀', '😀'],
  ]) {
    const bytes = Buffer.from(value);
    const min = truncateBound('string', bytes, { truncate: width }, false);
    const maxBound = truncateBound('string', bytes, { truncate: width }, true);
    assert.equal(min.toString(), lower);
    assert.equal(maxBound?.toString() ?? null, upper);
  }
  assert.throws(() => truncateBound('string', Buffer.from([97, 255]), {
    truncate: 1,
  }, false), TypeError);
});

test('bounds truncated partitions using only the required prefix', () => {
  const transform = { kind: 'truncate', width: 2 };
  const value = '😀a' + 'x'.repeat(100_000);
  assert.deepEqual(partitionSourceBounds('string', transform, value), {
    lower: value, upper: '😀b',
  });
  assert.deepEqual(partitionSourceBounds('string', transform, '😀'), {
    lower: '😀', upper: '😀',
  });
});
