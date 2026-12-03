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

test('rejects malformed Mumbling headers and descriptor streams', () => {
  const header = (cardinality, containers) => {
    const bytes = Buffer.alloc(6);
    bytes[0] = 1;
    bytes.writeUIntLE(cardinality, 1, 3);
    bytes.writeUInt16LE(containers, 4);
    return bytes;
  };
  const corrupt = (input) => assert.throws(
    () => decodeMumblingBitmap(input),
    { icebergCode: 'CORRUPT_DATA' },
  );

  corrupt(Buffer.alloc(5));
  corrupt(Buffer.from([0, 0, 0, 0, 0, 0]));
  corrupt(header(0, 8_193));
  corrupt(header(257, 1));
  corrupt(Buffer.concat([header(0, 1), Buffer.of(0)]));
  corrupt(Buffer.concat([header(0, 1), Buffer.of(9, 0, 0)]));
  corrupt(Buffer.concat([header(0, 1), Buffer.of(1, 1, 0)]));
  corrupt(Buffer.concat([header(0, 1), Buffer.of(0, 2, 0)]));
  corrupt(Buffer.concat([header(0, 1), Buffer.of(1, 0, 0)]));

  corrupt(Buffer.concat([
    header(0, 1), Buffer.of(0x11, 1, 0, 0, 1, 0x80),
  ]));
  corrupt(Buffer.concat([
    header(0, 1), Buffer.of(0x11, 1, 0, 0, 0, 0),
  ]));
  corrupt(Buffer.concat([
    header(0, 2), Buffer.of(0x11, 2, 0, 0, 0, 0xc0),
  ]));
  assert.throws(
    () => decodeMumblingBitmap(Buffer.concat([
      header(0, 1), Buffer.of(0, 0, 64),
    ])),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
});

test('rejects malformed Mumbling containers and invalid encoder positions', () => {
  const header = (cardinality, containers) => {
    const bytes = Buffer.alloc(6);
    bytes[0] = 1;
    bytes.writeUIntLE(cardinality, 1, 3);
    bytes.writeUInt16LE(containers, 4);
    return bytes;
  };
  const corrupt = (input) => assert.throws(
    () => decodeMumblingBitmap(input),
    { icebergCode: 'CORRUPT_DATA' },
  );

  corrupt(Buffer.concat([header(32, 1), Buffer.of(0, 0, 32)]));
  corrupt(Buffer.concat([
    header(32, 1), Buffer.of(0, 0, 32), Buffer.alloc(32),
  ]));
  corrupt(Buffer.concat([
    header(2, 1), Buffer.of(2, 0, 0, 0x80, 2, 1),
  ]));
  corrupt(Buffer.concat([
    header(2, 1), Buffer.of(1, 0, 0, 0x80, 0),
  ]));
  corrupt(Buffer.concat([header(0, 0), Buffer.of(0)]));

  assert.throws(() => encodeMumblingBitmap([1]), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => encodeMumblingBitmap([-1n]), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  const empty = decodeMumblingBitmap(encodeMumblingBitmap([]));
  assert.equal(empty.cardinality, 0);
  assert.equal(empty.lastPosition, -1n);
  assert.equal(empty.has(-1n), false);
  assert.deepEqual([...empty.positions()], []);
});

test('encodes dense containers and PFOR descriptor exceptions', () => {
  const roundTrip = (counts) => {
    const positions = [];
    for (let container = 0; container < counts.length; container++) {
      for (let position = 0; position < counts[container]; position++) {
        positions.push(BigInt(container * 256 + position));
      }
    }
    if (positions.length) {
      positions.push(positions[0]);
    }
    const expected = [...new Set(positions)];
    const bitmap = decodeMumblingBitmap(encodeMumblingBitmap(positions));

    assert.equal(bitmap.cardinality, expected.length);
    assert.deepEqual([...bitmap.positions()], expected);
    assert.equal(bitmap.has(expected.at(-1)), true);
    assert.equal(bitmap.has(expected.at(-1) + 1n), false);
  };

  roundTrip([15, 32]);
  roundTrip([0, ...Array(254).fill(15), 32]);
});
