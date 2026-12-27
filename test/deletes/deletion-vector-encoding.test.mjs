import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mergeDeletionVector } from '../../dist/deletes/deletion-vector.js';
import { PositionSet } from '../../dist/deletes/position-set.js';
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

test('merges mixed Roaring containers without changing the source vector', () => {
  const width = 65536;
  const high = 1n << 53n;
  const last = (1n << 63n) - 1n;
  const prior = [
    // Full run, sparse array, alternating bitset and unaligned partial runs.
    ...Array.from({ length: width }, (_, i) => i),
    width, width + 3, width + 21,
    ...Array.from({ length: width / 2 }, (_, i) => 2 * width + 2 * i),
    3 * width + 1, 3 * width + 2, 3 * width + 6,
    ...Array.from({ length: 513 }, (_, i) => 3 * width + 13 + i),
    ...Array.from({ length: 600 }, (_, i) => 4 * width - 600 + i),
    high - 1n, high, high + 1n,
    ...Array.from({ length: 4097 }, (_, i) => last - 2n * BigInt(i)),
  ];
  const { bytes } = encodeDeletionVector(prior);
  const original = Buffer.from(bytes);
  const vector = decodeDeletionVector(bytes);
  const extra = [
    0, width - 1, width + 7, 2 * width, 2 * width + 1,
    3 * width, 3 * width + 3, 3 * width + 12, 3 * width + 526,
    high, high + 3n, last - 1n,
  ];
  const expected = PositionSet.from([...prior, ...extra]);
  const merged = PositionSet.from(extra);
  mergeDeletionVector(merged, vector);
  mergeDeletionVector(merged, vector);
  assert.equal(merged.size, expected.size);
  assert.equal(merged.max, last);
  assert.deepEqual([...merged], [...expected]);
  assert.deepEqual(
    encodeDeletionVector(merged), encodeDeletionVector(expected),
  );
  assert.deepEqual(bytes, original);

  const copy = new PositionSet();
  mergeDeletionVector(copy, vector);
  assert.deepEqual(encodeDeletionVector(copy).bytes, original);
  copy.add(2 * width + 1);
  assert.equal(vector.has(BigInt(2 * width + 1)), false);
});

test('merging empty or overlapping vectors preserves the previous maximum', () => {
  const positions = PositionSet.from([100000n]);
  for (const prior of [[], [5, 9], Array.from({ length: 600 }, (_, i) => i)]) {
    const vector = decodeDeletionVector(encodeDeletionVector(prior).bytes);
    mergeDeletionVector(positions, vector);
    assert.equal(positions.max, 100000n);
  }
  assert.equal(positions.size, 601);
  // A structurally compatible vector can supply only the public iterator.
  const vector = decodeDeletionVector(encodeDeletionVector([9, 100001]).bytes);
  mergeDeletionVector(positions, { ...vector });
  assert.equal(positions.size, 602);
  assert.equal(positions.max, 100001n);
});
