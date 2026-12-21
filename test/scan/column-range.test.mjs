import assert from 'node:assert/strict';
import { test } from 'node:test';
import { appendColumnRange } from '../../dist/rows/column-range.js';

test('appends column ranges with offsets and exclusions', () => {
  for (const values of [[0, null, 2, 3, 4], Int32Array.of(0, 1, 2, 3, 4)]) {
    const target = ['first'];
    appendColumnRange(target, values, 1, 4);
    appendColumnRange(target, values, 2, 5, Uint8Array.of(0, 1, 0));
    appendColumnRange(target, values, 4, 4);
    assert.deepEqual(target, ['first', values[1], 2, 3, 2, 4]);
  }
});
