import assert from 'node:assert/strict';
import test from 'node:test';
import { utf8Length } from '../../dist/web/runtime/utf8-length.js';

test('counts UTF-8 bytes for ASCII, multibyte, and unpaired surrogates', () => {
  for (const value of [
    '',
    'iceberg',
    'é',
    '中',
    '😀',
    '\uD800',
    '\uDC00',
  ]) {
    assert.equal(utf8Length(value), Buffer.byteLength(value));
  }
});
