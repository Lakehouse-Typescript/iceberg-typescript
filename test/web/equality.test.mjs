import assert from 'node:assert/strict';
import { test } from 'node:test';
import { isDeepStrictEqual as nodeEqual } from 'node:util';
import { isDeepStrictEqual } from '../../dist/web/crypto/equality.js';

test('browser equality matches Node for Iceberg metadata and row values', () => {
  const values = [
    [{ id: 1, fields: ['a', 'b'] }, { fields: ['a', 'b'], id: 1 }],
    [{ fields: ['a', 'b'] }, { fields: ['b', 'a'] }],
    [{ initial: undefined }, {}],
    [{ count: 1n }, { count: 1 }],
    [Object.create(null), {}],
    [Array(1), []],
    [Array(1), [undefined]],
    [Uint8Array.of(1, 2), Uint8Array.of(1, 2)],
    [Uint8Array.of(1, 2), Uint8Array.of(2, 1)],
    [Float32Array.of(-0, NaN), Float32Array.of(0, NaN)],
    [new Date(0), new Date(1)],
    [
      new Map([[1, Uint8Array.of(1)], [2, Uint8Array.of(2)]]),
      new Map([[2, Uint8Array.of(2)], [1, Uint8Array.of(1)]]),
    ],
    [new Map([[1, [1n]]]), new Map([[1, [2n]]])],
  ];
  for (const [left, right] of values) {
    assert.equal(isDeepStrictEqual(left, right), nodeEqual(left, right));
  }
});
