import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeDeletionVector,
  encodeDeletionVector,
} from '../../dist/entrypoints/puffin.js';

test('writes mixed Roaring containers from a single pass over positions', () => {
  const width = 65536;
  const high = 1n << 32n;
  const last = (1n << 63n) - 1n;
  const expected = [
    // A full run, a sparse array, then the array/bitset boundary.
    ...Array.from({ length: width }, (_, i) => BigInt(i)),
    BigInt(width), BigInt(width + 7), BigInt(width + 20),
    ...Array.from({ length: 4096 }, (_, i) => BigInt(2 * width + 8 * i)),
    ...Array.from({ length: 4097 }, (_, i) => BigInt(3 * width + 9 * i)),
    // Runs cross bytes, include gaps, and end on a container boundary.
    ...Array.from({ length: 600 }, (_, i) => BigInt(4 * width + 7 + i)),
    ...Array.from({ length: 513 }, (_, i) => BigInt(5 * width - 513 + i)),
    high - 1n, high, high + 7n, last - 1n, last,
  ];
  function* input() {
    yield last;
    yield width;
    for (let i = expected.length - 1; i >= 0; i--) {
      yield expected[i];
      if (i % 7 === 0) {
        yield expected[i];
      }
    }
    yield 0;
  }
  const { bytes, cardinality } = encodeDeletionVector(input());
  assert.equal(cardinality, BigInt(expected.length));
  assert.deepEqual(bytes, encodeDeletionVector(expected).bytes);
  const vector = decodeDeletionVector(bytes);
  assert.equal(vector.cardinality, cardinality);
  assert.deepEqual([...vector.positions()], expected);
  assert.equal(vector.has(last - 2n), false);
});

test('deletion vectors preserve empty frames and reject invalid positions', () => {
  assert.equal(
    encodeDeletionVector([]).bytes.toString('hex'),
    '0000000cd1d339640000000000000000bf18480c',
  );
  for (const bad of [-1n, 1.5, 2 ** 53, 1n << 63n]) {
    assert.throws(() => encodeDeletionVector([0n, bad]), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
});
