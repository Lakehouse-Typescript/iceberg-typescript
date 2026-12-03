import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  clearBit,
  copyNullBits,
  countByteBits,
  setBit,
  validBitmap,
} from '../../dist/rows/validity-bitmap.js';

test('creates valid bitmaps and counts set bits', () => {
  assert.deepEqual(validBitmap(0), new Uint8Array());
  assert.deepEqual(validBitmap(8), Uint8Array.of(0xff));
  assert.deepEqual(validBitmap(9), Uint8Array.of(0xff, 1));
  assert.deepEqual([0, 1, 0x55, 0xff].map(countByteBits), [0, 1, 4, 8]);
});

test('copies null bits across byte boundaries', () => {
  const target = validBitmap(8);
  assert.equal(copyNullBits(Uint8Array.of(0b10101010), 0, 8, target, 0), 4);
  assert.deepEqual(target, Uint8Array.of(0b10101010));

  const shifted = validBitmap(8);
  assert.equal(copyNullBits(Uint8Array.of(0), 0, 2, shifted, 7), 2);
  assert.deepEqual(shifted, Uint8Array.of(0b01111111));
});

test('treats missing source and target bytes as zero', () => {
  assert.equal(copyNullBits(new Uint8Array(), 0, 128, new Uint8Array(), 0),
    128);
  assert.equal(copyNullBits(new Uint8Array(), 0, 1, new Uint8Array(), 0), 1);
  assert.equal(copyNullBits(new Uint8Array(), 0, 1, Uint8Array.of(0xff), 0),
    1);

  const bitmap = new Uint8Array();
  setBit(bitmap, 3);
  clearBit(bitmap, 3);
  assert.deepEqual(bitmap, new Uint8Array());
});
