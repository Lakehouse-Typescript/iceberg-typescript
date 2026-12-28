import assert from 'node:assert/strict';
import test from 'node:test';
import { isUuid } from '../../dist/metadata/schema/values.js';
import { formatUuid, uuidBytes } from '../../dist/values/index.js';

test('validates each UUID digit and separator in its fixed position', () => {
  const text = 'f79C3E09-677c-4Bbd-a479-3f349cb785E7';
  assert.ok(isUuid(text));
  assert.ok(!isUuid(text.slice(1)));
  assert.ok(!isUuid(text + '0'));
  for (let i = 0; i < text.length; i++) {
    const allowed = text[i] === '-' ? '-' : '0123456789abcdefABCDEF';
    for (let code = 0; code <= 128; code++) {
      const char = String.fromCharCode(code);
      const input = text.slice(0, i) + char + text.slice(i + 1);
      assert.equal(isUuid(input), allowed.includes(char), input);
    }
  }
  assert.ok(!isUuid('ｆ' + text.slice(1)));
});

test('formats UUIDs from sliced bytes in big-endian order', () => {
  const data = Uint8Array.from({ length: 258 }, (_, i) => i - 1);
  for (let i = 1; i <= 256; i += 16) {
    const bytes = data.subarray(i, i + 16);
    const text = formatUuid(bytes);
    assert.equal(text.replaceAll('-', ''), Buffer.from(bytes).toString('hex'));
    assert.deepEqual(uuidBytes(text.toUpperCase()), Buffer.from(bytes));
  }
  assert.throws(() => formatUuid(data.subarray(0, 15)),
    { icebergCode: 'INVALID_ARGUMENT' });
});
