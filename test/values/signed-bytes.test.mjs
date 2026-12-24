import assert from 'node:assert/strict';
import test from 'node:test';
import { signedBytes, signedValue } from '../../dist/values/index.js';

test('decimal bytes preserve the sign at every fixed-width boundary', () => {
  for (let width = 1; width <= 16; width++) {
    const sign = 1n << BigInt(width * 8 - 1);
    for (const n of [-sign, -sign + 1n, -1n, 0n, 1n, sign - 1n]) {
      const encoded = signedBytes(n, width);
      const minimal = signedBytes(n);
      assert.equal(encoded.length, width);
      assert.equal(signedValue(encoded), n);
      assert.deepEqual(minimal, encoded.subarray(width - minimal.length));
    }
    assert.throws(() => signedBytes(sign, width), /does not fit/);
    assert.throws(() => signedBytes(-sign - 1n, width), /does not fit/);
  }
  assert.equal(signedBytes(-129n).toString('hex'), 'ff7f');
  assert.equal(signedBytes(128n).toString('hex'), '0080');
});
