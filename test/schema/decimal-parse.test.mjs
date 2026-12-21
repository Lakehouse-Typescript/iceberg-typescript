import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decimalValue, formatDecimal } from '../../dist/values/index.js';

test('reads fixed-scale decimal strings without losing precision', () => {
  for (const precision of [1, 2, 8, 18, 38]) {
    const limit = 10n ** BigInt(precision);
    for (const scale of [0, Math.floor(precision / 2), precision]) {
      const type = `decimal(${precision},${scale})`;
      for (const value of [0n, 1n, -1n, limit - 1n, 1n - limit]) {
        assert.equal(decimalValue(type, formatDecimal(value, scale)), value);
      }
    }
  }
});

test('retains validation and alternate decimal spellings', () => {
  const type = 'decimal(5,2)';
  for (const [text, value] of [
    ['+1.2', 120n], ['001.20', 120n], ['-0.00', 0n],
    ['12e-1', 120n], ['1.200', 120n], ['-12.34', -1234n],
  ]) {
    assert.equal(decimalValue(type, text), value);
  }
  assert.throws(() => decimalValue(type, '1000.00'), /precision/);
  assert.throws(() => decimalValue(type, '1.234'), /scale/);
  assert.throws(() => decimalValue(type, '1.2x'), /Invalid value/);
});
