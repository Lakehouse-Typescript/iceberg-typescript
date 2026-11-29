import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeMumblingBitmap,
  encodeMumblingBitmap,
} from '../../dist/deletes/mumbling-bitmap.js';

test(
  'Mumbling bitmap reads sparse positions and ignores the low bits of dense descriptors',
  () => {
    const sparse = Buffer.from('0103000001000000030022ff', 'hex');
    const sparseBitmap = decodeMumblingBitmap(sparse);
    assert.deepEqual([...sparseBitmap.positions()], [0n, 34n, 255n]);
    assert.equal(sparseBitmap.lastPosition, 255n);
    assert.deepEqual(
      Buffer.from(encodeMumblingBitmap([34n, 255n, 0n, 0n])),
      sparse,
    );
    const dense = Buffer.concat([
      Buffer.from('01200000010000003f', 'hex'),
      Buffer.from('ffffffff', 'hex'),
      Buffer.alloc(28),
    ]);
    const denseBitmap = decodeMumblingBitmap(dense);
    assert.deepEqual([...denseBitmap.positions()],
      Array.from({ length: 32 }, (_, index) => BigInt(index)));
    assert.equal(denseBitmap.lastPosition, 31n);
  },
);

test(
  'Mumbling accepts separately packed PFOR exceptions and handles the full bitmap range',
  () => {
    const descriptors = Buffer.from('3201060901e0', 'hex');
    const header = Buffer.from('013500000400', 'hex');
    const sparse = (count) =>
      Buffer.from(Array.from({ length: count }, (_, index) => index));
    const dense = Buffer.concat([
      Buffer.from('ffffffff', 'hex'),
      Buffer.alloc(28),
    ]);
    const bitmap = decodeMumblingBitmap(
      Buffer.concat([
        header,
        descriptors,
        sparse(6),
        dense,
        sparse(8),
        sparse(7),
      ]),
    );
    assert.equal(bitmap.has(5n), true);
    assert.equal(bitmap.has(31n), false);
    assert.equal(bitmap.has(287n), true);
    assert.equal(bitmap.has(288n), false);
    const positions = [0n, 65535n, 65536n, 999999n, 2097151n];
    const roundTrip = decodeMumblingBitmap(encodeMumblingBitmap(positions));
    assert.deepEqual([...roundTrip.positions()], positions);
    assert.equal(roundTrip.has(2097152n), false);
    assert.throws(() => encodeMumblingBitmap([2097152n]), /position/);
    assert.throws(
      () =>
        decodeMumblingBitmap(encodeMumblingBitmap(positions).subarray(0, -1)),
      /[Tt]runcated/,
    );
  },
);
