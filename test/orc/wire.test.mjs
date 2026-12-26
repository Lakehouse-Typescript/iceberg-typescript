import assert from 'node:assert/strict';
import { test } from 'node:test';
import { brotliCompressSync, deflateRawSync } from 'node:zlib';
import { decodeOrc, decodeOrcFile } from '../../dist/orc/index.js';
import {
  integerRle,
  integerRleInt32,
  integerRleNumbers,
} from '../../dist/orc/read/integer-rle.js';
import {
  byteRle,
  Bytes,
  orcDecompress,
  Proto,
  safeNumber,
  zigzag,
} from '../../dist/orc/wire.js';
import { orcWriteCompression } from '../../dist/orc/write/wire.js';
import { mockMethod } from '../runtime/helpers.mjs';

test('decodes exact ORC direct runs after non-byte-aligned seeks', () => {
  const widths = [
    ...Array.from({ length: 24 }, (_, index) => index + 1),
    26,
    28,
    30,
    32,
  ];
  for (const [code, width] of widths.entries()) {
    const maximum = (1n << BigInt(width)) - 1n;
    const values = [maximum, 0n, 1n, maximum >> 1n, maximum & ~1n];
    const packed = values.reduce(
      (run, value) => (run << BigInt(width)) | value,
      0n,
    );
    const bitCount = values.length * width;
    const padding = (8 - (bitCount % 8)) % 8;
    const hex = (packed << BigInt(padding))
      .toString(16)
      .padStart((bitCount + padding) / 4, '0');
    const input = Buffer.concat([
      Buffer.from([0x40 | (code << 1), values.length - 1]),
      Buffer.from(hex, 'hex'),
    ]);
    const signed = values.map((value) =>
      Number(value & 1n ? -(value >> 1n) - 1n : value >> 1n),
    );
    assert.deepEqual(
      integerRleNumbers(input, 5, false, true),
      values.map(Number),
    );
    assert.deepEqual(integerRleNumbers(input, 5, true, true), signed);
    assert.deepEqual(integerRleInt32(input, 5), Int32Array.from(signed));
    assert.deepEqual(
      integerRleNumbers(input, 3, true, true, 1),
      signed.slice(1, 4),
    );
    assert.throws(
      () => integerRleNumbers(input.subarray(0, -1), 5, true, true),
      /Truncated ORC stream/,
    );
  }
});

function signedVarint(value) {
  let encoded = value < 0n ? -2n * value - 1n : 2n * value;
  const bytes = [];
  while (encoded >= 128n) {
    bytes.push(Number(encoded & 127n) | 128);
    encoded >>= 7n;
  }
  bytes.push(Number(encoded));
  return bytes;
}

function packBits(values, width) {
  const bits = values.reduce(
    (packed, value) => (packed << BigInt(width)) | BigInt(value),
    0n,
  );
  const byteLength = Math.ceil((values.length * width) / 8);
  const padding = byteLength * 8 - values.length * width;
  return Buffer.from(
    (bits << BigInt(padding)).toString(16).padStart(byteLength * 2, '0'),
    'hex',
  );
}

function compressedOrcBlock(bytes) {
  const header = Buffer.alloc(3);
  header.writeUIntLE(bytes.length * 2, 0, 3);
  return Buffer.concat([header, bytes]);
}

function storedOrcBlock(bytes) {
  const header = Buffer.alloc(3);
  header.writeUIntLE(bytes.length * 2 + 1, 0, 3);
  return Buffer.concat([header, bytes]);
}

function patchedRun({
  base,
  count,
  offsets,
  patches,
  gapWidth = 8,
  patchWidth = 2,
}) {
  const widths = [
    ...Array.from({ length: 24 }, (_, index) => index + 1),
    26,
    28,
    30,
    32,
    40,
    48,
    56,
    64,
  ];
  const widthCode = 0;
  const patchWidthCode = widths.indexOf(patchWidth);
  const combinedWidth = patchWidth + gapWidth;
  const combinedCode = widths.find((width) => width >= combinedWidth);
  const baseByte = base < 0n ? (1n << 7n) | -base : base;
  const patchValues = patches.map(([skip, patch]) =>
    (skip << patchWidth) | patch
  );
  const countMinusOne = count - 1;
  return Buffer.concat([
    Buffer.from([
      0x80 | (widthCode << 1) | (countMinusOne >>> 8),
      countMinusOne & 255,
      patchWidthCode,
      ((gapWidth - 1) << 5) | patches.length,
      Number(baseByte),
    ]),
    packBits(offsets, 1),
    packBits(patchValues, combinedCode),
  ]);
}

test('decodes ORC patched-base runs and rejects malformed patches', () => {
  const positive = patchedRun({
    base: 10n,
    count: 4,
    offsets: [0, 1, 0, 1],
    patches: [[2, 3]],
  });
  assert.deepEqual(integerRle(positive, 4, false, true), [
    10n, 11n, 16n, 11n,
  ]);
  assert.deepEqual(integerRleNumbers(positive, 4, true, true), [
    10, 11, 16, 11,
  ]);

  const negative = patchedRun({
    base: -5n,
    count: 3,
    offsets: [0, 0, 1],
    patches: [[0, 2]],
  });
  assert.deepEqual(integerRle(negative, 3, true, true), [-1n, -5n, -4n]);

  const continuedGap = patchedRun({
    base: 0n,
    count: 257,
    offsets: Array(257).fill(0),
    patches: [[255, 0], [1, 1]],
  });
  const farValues = integerRle(continuedGap, 257, false, true);
  assert.equal(farValues[256], 2n);
  assert.equal(farValues[255], 0n);

  const noPatches = Buffer.from(positive);
  noPatches[3] &= 0xe0;
  assert.throws(
    () => integerRle(noPatches, 4, false, true),
    /Invalid ORC integer patch widths/,
  );

  const invalidGap = patchedRun({
    base: 0n,
    count: 2,
    offsets: [0, 0],
    patches: [[2, 1]],
    gapWidth: 1,
    patchWidth: 26,
  });
  assert.throws(
    () => integerRle(invalidGap, 2, false, true),
    /Invalid ORC integer patch gap/,
  );

  const invalidLocation = patchedRun({
    base: 0n,
    count: 2,
    offsets: [0, 0],
    patches: [[2, 1]],
  });
  assert.throws(
    () => integerRle(invalidLocation, 2, false, true),
    /Invalid ORC integer patch location/,
  );

  const zeroPatch = patchedRun({
    base: 0n,
    count: 2,
    offsets: [0, 0],
    patches: [[0, 0]],
  });
  assert.throws(
    () => integerRle(zeroPatch, 2, false, true),
    /Invalid ORC integer patch location/,
  );

  const incompleteGap = patchedRun({
    base: 0n,
    count: 2,
    offsets: [0, 0],
    patches: [[255, 0]],
  });
  assert.throws(
    () => integerRle(incompleteGap, 2, false, true),
    /Incomplete ORC integer patch/,
  );
});

test('decodes ORC fixed, wide direct, and partially sought integer runs', () => {
  assert.deepEqual(
    integerRle(Buffer.from([0x00, 9]), 3, true, true),
    [-5n, -5n, -5n],
  );
  assert.deepEqual(
    integerRle(Buffer.from([0x00, 10]), 3, false, true),
    [10n, 10n, 10n],
  );

  const wideValues = [5n, (1n << 39n) - 1n];
  const wide = Buffer.concat([
    Buffer.from([0x40 | (28 << 1), 1]),
    packBits(wideValues, 40),
  ]);
  assert.deepEqual(integerRle(wide, 2, false, true), wideValues);
  assert.deepEqual(integerRleNumbers(wide, 2, false, true),
    wideValues.map(Number));

  const v1 = Buffer.from([253, 2, 4, 6]);
  assert.deepEqual(integerRleNumbers(v1, 1, false, false, 1), [4]);
  assert.deepEqual(
    integerRle(Buffer.from([254, 10, 20]), 1, false, false, 1),
    [20n],
  );
  assert.throws(
    () => integerRleNumbers(v1, 1, false, false),
    /ORC integer run exceeds expected values/,
  );
  assert.throws(
    () => integerRle(v1, 1, false, false),
    /ORC integer run exceeds expected values/,
  );

  const firstPacked = Buffer.from([0x40, 2, 0b01011000]);
  assert.deepEqual(integerRle(firstPacked, 3, false, true), [0n, 1n, 0n]);
  const secondFixed = Buffer.from([
    0xc0, 2, 20, ...signedVarint(2n),
  ]);
  assert.deepEqual(integerRle(secondFixed, 3, false, true), [
    20n, 22n, 24n,
  ]);
  assert.deepEqual(
    integerRleNumbers(Buffer.concat([firstPacked, secondFixed]), 1, false,
      true, 4),
    [22],
  );
  assert.throws(
    () => integerRle(Buffer.from([0xc2, 0, 20, ...signedVarint(2n)]),
      1, false, true),
    /Invalid ORC integer delta run/,
  );
  assert.throws(
    () => integerRle(Buffer.from([0x00, 10, 0]), 3, false, true),
    /Unexpected bytes after ORC integer stream/,
  );
});

test('decodes legacy ORC numeric runs with seeks and full-width values', () => {
  for (const base of [
    -(2n ** 63n),
    -(2n ** 53n),
    -(2n ** 48n),
    -37n,
    29n,
    2n ** 53n,
    2n ** 63n - 1n,
  ]) {
    const delta = base > 0n ? -1n : 1n;
    const input = Buffer.from([
      254,
      ...signedVarint(base),
      ...signedVarint(-1n),
      2,
      Number(delta & 255n),
      ...signedVarint(base),
    ]);
    const expected = integerRle(input, 7, true, false).map(Number);
    assert.deepEqual(integerRleNumbers(input, 7, true, false), expected);
    assert.deepEqual(
      integerRleNumbers(input, 4, true, false, 1),
      expected.slice(1, 5),
    );
    assert.deepEqual(
      integerRleNumbers(input, 2, true, false, 4),
      expected.slice(4, 6),
    );
    assert.throws(
      () => integerRleNumbers(input.subarray(0, -1), 7, true, false),
      /Truncated ORC stream/,
    );
  }
  const maxUnsigned = Buffer.from([255, ...Array(9).fill(255), 1]);
  assert.deepEqual(integerRleNumbers(maxUnsigned, 1, false, false), [
    Number(2n ** 64n - 1n),
  ]);
  assert.throws(
    () =>
      integerRleNumbers(
        Buffer.from([255, ...Array(9).fill(255), 2]),
        1,
        false,
        false,
      ),
    /ORC varint overflow/,
  );
  assert.throws(
    () => integerRleNumbers(Buffer.from([0, 1, 0, 0]), 3, false, false),
    /after ORC integer stream/,
  );
  const minimum = -2_147_483_648n;
  const literal = Buffer.from([255, ...signedVarint(minimum)]);
  const run = Buffer.from([0, 1, ...signedVarint(minimum)]);
  assert.deepEqual(
    integerRleInt32(Buffer.concat([literal, run]), 4, false),
    Int32Array.from([minimum, minimum, minimum + 1n, minimum + 2n], Number),
  );
  assert.throws(
    () =>
      integerRleInt32(
        Buffer.from([255, ...signedVarint(minimum - 1n)]),
        1,
        false,
      ),
    /signed 32-bit integer/,
  );
  assert.throws(
    () =>
      integerRleInt32(
        Buffer.from([0, 255, ...signedVarint(minimum)]),
        3,
        false,
      ),
    /signed 32-bit integer/,
  );
});

test('decodes single ORC compression blocks with owned output', () => {
  for (const rows of [20, 4096]) {
    const data = Buffer.from('ORC stream '.repeat(rows));
    for (const onDisk of [data, deflateRawSync(data)]) {
      const header = Buffer.alloc(3);
      header.writeUIntLE(onDisk.length * 2 + Number(onDisk === data), 0, 3);
      const input = Buffer.concat([header, onDisk]);
      const output = orcDecompress(input, 1, data.length);
      assert.deepEqual(output, data);
      assert.equal(output.buffer.byteLength, data.length);
      output[0] = 0;
      assert.deepEqual(input.subarray(3), onDisk);
    }
  }
});

test('covers ORC wire primitives and malformed protobuf boundaries', () => {
  const bytes = new Bytes(Buffer.from([0x7f, 0x80, 0x01, 0x01]));
  assert.equal(bytes.byte(), 0x7f);
  assert.equal(bytes.smallVarint(), 128);
  assert.equal(bytes.smallVarint(), 1);
  assert.equal(bytes.remaining, 0);
  assert.throws(() => bytes.byte(), /Truncated ORC stream/);
  assert.equal(
    new Bytes(Buffer.from([...Array(7).fill(0x80), 1])).smallVarint(),
    1n << 49n,
  );
  assert.throws(() => new Bytes(Buffer.from([0x80])).varint(7),
    /ORC varint overflow/);
  assert.equal(new Bytes(Buffer.from([1, 2])).bigEndian(2), 0x0102n);
  assert.throws(() => new Bytes(Buffer.alloc(1)).take(2),
    /Truncated ORC stream/);
  assert.throws(() => new Bytes(Buffer.alloc(1)).take(-1),
    /Truncated ORC stream/);
  assert.throws(() => new Bytes(Buffer.alloc(1)).take(0.5),
    /Truncated ORC stream/);
  assert.equal(safeNumber(12n, 'value'), 12);
  assert.throws(() => safeNumber(-1n, 'value'), /Invalid ORC value/);
  assert.throws(() => safeNumber(BigInt(Number.MAX_SAFE_INTEGER) + 1n, 'value'),
    /Invalid ORC value/);
  assert.equal(zigzag(0n), 0n);
  assert.equal(zigzag(3n), -2n);

  const fixed = Buffer.alloc(8);
  fixed.writeDoubleLE(3.5);
  const nested = Buffer.from([8, 7]);
  const proto = new Proto(Buffer.concat([
    Buffer.from([8, 1, 8, 2]),
    Buffer.from([17]), fixed,
    Buffer.from([26, 2, 0x61, 0x62]),
    Buffer.from([34, nested.length]), nested,
    Buffer.from([37, 1, 2, 3, 4]),
    Buffer.from([42, 8]), fixed,
  ]));
  assert.equal(proto.has(1), true);
  assert.equal(proto.has(99), false);
  assert.equal(proto.uint(1), 2n);
  assert.equal(proto.uint(99, 42n), 42n);
  assert.equal(proto.number(1), 2);
  assert.deepEqual(proto.uints(1), [1, 2]);
  assert.equal(proto.double(2), 3.5);
  assert.deepEqual(proto.fixed64(99), []);
  assert.deepEqual(proto.fixed64(2), [fixed]);
  assert.deepEqual(proto.fixed64(5), [fixed]);
  assert.deepEqual(proto.buffers(3), [Buffer.from('ab')]);
  assert.deepEqual(proto.texts(3), ['ab']);
  assert.equal(proto.text(3), 'ab');
  assert.equal(proto.text(99), undefined);
  assert.deepEqual(proto.messages(4).map((message) => message.uint(1)), [7n]);
  assert.deepEqual(proto.buffers(99), []);
  assert.deepEqual(proto.messages(99), []);

  assert.throws(
    () => new Proto(Buffer.from([0])), /Invalid ORC protobuf field/,
  );
  assert.throws(() => new Proto(Buffer.from([11])),
    /Unsupported ORC protobuf wire type/);
  assert.throws(() => new Proto(Buffer.from([13, 1])),
    /Truncated ORC stream/);
  assert.throws(() => new Proto(Buffer.from([18, 2, 1])),
    /Truncated ORC stream/);
  assert.throws(() => new Proto(Buffer.from([8])).uint(1),
    /Truncated ORC stream/);

  const length = new Proto(Buffer.from([10, 1, 97]));
  assert.throws(() => length.uint(1), /Invalid ORC protobuf integer/);
  assert.throws(() => length.double(1), /Invalid ORC protobuf double/);
  assert.throws(() => length.fixed64(1), /Invalid ORC protobuf fixed64/);
  assert.deepEqual(length.uints(1), [97]);
  assert.deepEqual(length.buffers(1), [Buffer.from('a')]);
  assert.throws(() => length.number(1), /Invalid ORC protobuf integer/);
  assert.equal(new Proto(Buffer.alloc(0)).double(1), undefined);
  assert.throws(() => new Proto(Buffer.from([10, 1, 0x80])).texts(1),
    TypeError);
  assert.throws(() => new Proto(Buffer.from([10, 1, 0])).messages(1),
    /Invalid ORC protobuf field/);
  assert.throws(() => new Proto(Buffer.from([10, 5, 255, 255, 255, 255, 16]))
    .uints(1, 32), /packed protobuf integer|varint overflow/);
  assert.throws(() => new Proto(Buffer.from([10, 1, 1])).fixed64(1),
    /Invalid ORC protobuf fixed64/);
  const fixedField = new Proto(Buffer.concat([Buffer.from([9]), fixed]));
  assert.throws(() => fixedField.uints(1), /Invalid ORC protobuf packed/);
  assert.throws(() => fixedField.buffers(1), /Invalid ORC protobuf bytes/);
  assert.throws(() => new Proto(Buffer.from([10, 1, 1])).number(1),
    /Invalid ORC protobuf integer/);
  assert.throws(() => new Proto(Buffer.from([
    8, 255, 255, 255, 255, 255, 255, 255, 127,
  ])).number(1), /Invalid ORC protobuf field/);
});

test('covers ORC byte RLE literal, repeat, seek, and bounds cases', () => {
  assert.deepEqual(byteRle(Buffer.from([0, 0x2a]), 3),
    Buffer.from([0x2a, 0x2a, 0x2a]));
  assert.deepEqual(byteRle(Buffer.from([0xfd, 1, 2, 3]), 3),
    Buffer.from([1, 2, 3]));
  assert.deepEqual(byteRle(Buffer.from([0xfd, 1, 2, 3]), 2, 1),
    Buffer.from([2, 3]));
  assert.deepEqual(byteRle(Buffer.from([0, 9, 0xfd, 1, 2, 3]), 2, 3),
    Buffer.from([1, 2]));
  assert.throws(() => byteRle(Buffer.from([0xfd, 1]), 2, 1),
    /Truncated ORC stream/);
  assert.throws(() => byteRle(Buffer.from([0, 1]), 2),
    /ORC byte run exceeds expected values/);
  assert.throws(() => byteRle(Buffer.from([0, 1, 0]), 3),
    /Unexpected bytes after ORC byte stream/);
  assert.deepEqual(byteRle(Buffer.alloc(0), 0), Buffer.alloc(0));
  assert.deepEqual(byteRle(Buffer.from([0, 1]), 0, 1), Buffer.alloc(0));
});

test('covers ORC compression codec and partial block boundaries', () => {
  const lzo = Buffer.from([18, 0x41, 17, 0, 0]);
  assert.deepEqual(orcDecompress(compressedOrcBlock(lzo), 3, 16),
    Buffer.from('A'));
  const brotli = Buffer.from('ORC Brotli block');
  const trailing = Buffer.concat([brotliCompressSync(brotli), Buffer.of(0)]);
  assert.throws(
    () => orcDecompress(compressedOrcBlock(trailing), 6, 256),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.deepEqual(
    orcDecompress(compressedOrcBlock(brotliCompressSync(brotli)), 6, 256),
    brotli,
  );
  assert.throws(
    () => orcDecompress(compressedOrcBlock(Buffer.from([0])), 7, 8),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );

  const repeatedLzo = Buffer.from([
    21, 0x61, 0x61, 0x61, 0x61, 0xe0, 0, 17, 0, 0,
  ]);
  assert.throws(
    () => orcDecompress(compressedOrcBlock(repeatedLzo), 3, 10),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.throws(
    () => orcDecompress(compressedOrcBlock(repeatedLzo), 3, 10, false, {
      storedBytes: 20,
      decodedBytes: 5,
    }),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );

  for (const partial of [Buffer.from([1]), Buffer.from([1, 2])]) {
    assert.deepEqual(orcDecompress(partial, 1, 16, true), Buffer.alloc(0));
  }
  assert.deepEqual(
    orcDecompress(Buffer.from([5, 0, 0, 0x41]), 1, 16, true),
    Buffer.alloc(0),
  );
  assert.throws(() => orcDecompress(Buffer.from([0, 0, 0]), 1, 16),
    /Invalid ORC compression block size/);
  assert.throws(() => orcDecompress(storedOrcBlock(Buffer.from([1, 2])), 1, 1),
    /Invalid ORC compression block size/);
  const fullLimit = Buffer.concat([
    storedOrcBlock(Buffer.from([1])),
    storedOrcBlock(Buffer.from([2])),
  ]);
  assert.throws(
    () => orcDecompress(fullLimit, 1, 4, false, {
      storedBytes: fullLimit.length,
      decodedBytes: 1,
    }),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
  assert.throws(() => orcDecompress(Buffer.from([1]), 1, 16),
    /Truncated ORC stream/);
});

test('bounds ORC compression output across blocks', () => {
  const raw = Buffer.alloc(48, 1);
  for (const name of ['zlib', 'snappy', 'lz4', 'zstd']) {
    const { encode, kind, blockSize } = orcWriteCompression({
      'write.orc.compression-codec': name,
    });
    const first = encode(raw);
    assert.equal(first[0] & 1, 0, name);
    assert.throws(
      () => orcDecompress(first, kind, raw.length - 1),
      { icebergCode: 'CORRUPT_DATA' },
      name,
    );
    const original = encode(Buffer.from([2]));
    assert.equal(original[0] & 1, 1, name);
    const input = Buffer.concat([first, original, first]);
    const expected = Buffer.concat([raw, Buffer.from([2]), raw]);
    const exact = { storedBytes: input.length, decodedBytes: expected.length };
    assert.deepEqual(
      orcDecompress(input, kind, blockSize, false, exact),
      expected,
      name,
    );
    for (const limit of ['storedBytes', 'decodedBytes']) {
      assert.throws(
        () => orcDecompress(input, kind, blockSize, false, {
          ...exact, [limit]: exact[limit] - 1,
        }),
        { icebergCode: 'DATA_SIZE_LIMIT' },
        name,
      );
    }
  }
});

test('reuses the ORC LZ4 scratch buffer across blocks', (t) => {
  const { kind, blockSize, encode } = orcWriteCompression({
    'write.orc.compression-codec': 'lz4',
  });
  const data = [Buffer.alloc(48, 1), Buffer.from([2]), Buffer.alloc(64, 3)];
  const blocks = data.map(encode);
  assert.deepEqual(blocks.map((block) => block[0] & 1), [0, 1, 0]);
  const input = Buffer.concat(blocks);
  const expected = Buffer.concat(data);
  const allocate = Buffer.allocUnsafe;
  let scratchAllocations = 0;
  mockMethod(t, Buffer, 'allocUnsafe', (size) => {
    scratchAllocations += Number(size === blockSize);
    return allocate(size);
  });

  assert.deepEqual(orcDecompress(input, kind, blockSize), expected);
  assert.equal(scratchAllocations, 1);
});

test(
  'checks ORC integer run bounds before storing signed 32-bit values',
  () => {
    const minimum = -2_147_483_648n;
    const maximum = 2_147_483_647n;
    for (const [base, delta] of [
      [minimum, 1n],
      [maximum, -1n],
    ]) {
      const fixed = Buffer.from([
        0xc0,
        3,
        ...signedVarint(base),
        ...signedVarint(delta),
      ]);
      assert.deepEqual(
        integerRleInt32(fixed, 4),
        Int32Array.from([0n, 1n, 2n, 3n], (index) =>
          Number(base + delta * index),
        ),
      );
      assert.throws(() => integerRleInt32(fixed, 3), /exceeds expected values/);
      assert.throws(
        () => integerRleInt32(Buffer.concat([fixed, Buffer.from([0])]), 4),
        /after ORC integer stream/,
      );
      const overflowing = Buffer.from([
        0xc0,
        3,
        ...signedVarint(base),
        ...signedVarint(-delta),
      ]);
      assert.throws(
        () => integerRleInt32(overflowing, 4),
        /Expected signed 32-bit integer/,
      );
    }
    const repeated = Buffer.from([0x20, 1, 0, 0, 0, 1]);
    assert.throws(
      () => integerRleInt32(repeated, 3),
      /Expected signed 32-bit integer/,
    );
  },
);

test(
  'decodes ORC variable deltas on both sides of the safe integer boundary',
  () => {
    for (const base of [
      100n,
      9_007_199_254_740_988n,
      -9_007_199_254_740_988n,
    ]) {
      for (const step of [-5n, 5n]) {
        const input = Buffer.from([
          0xc4,
          4,
          ...signedVarint(base),
          ...signedVarint(step),
          0x87,
          0x80,
        ]);
        const direction = step < 0n ? -1n : 1n;
        const second = base + step;
        const expected = [
          base,
          second,
          second + direction * 4n,
          second + direction * 5n,
          second + direction * 12n,
        ].map(Number);
        assert.deepEqual(integerRleNumbers(input, 5, true, true), expected);
        assert.deepEqual(
          integerRleNumbers(input, 2, true, true, 2),
          expected.slice(2, 4),
        );
      }
    }
  },
);

test(
  'keeps the shape of legacy ORC collections with unknown elements and values',
  async () => {
    // Apache ORC 1.9.9 output without Iceberg IDs. Populated collections have
    // only null elements or values.
    const bytes = Buffer.from(
      [
        'T1JD/2BCASD/AP9gQgEgYWJAAcD/AAoGCAAQARgCCgYIAhABGAMKBggAEAIYAgoG' +
          'CAEQAhgACgYIABADGAIKBggCEAMYAwoG',
        'CAEQBBgCCgYIAhAEGAMKBggAEAUYAgoGCAEQBRgAEgIIABICCAISAggCEgIIAhIC' +
          'CAISAggCCjwKBAgAUAAKCAgAUABYBWIA',
        'CgoIABICGABQAFgCCggIAFAAWAViAAoICAAiAFAAWAUKCggAEgIYAFAAWAIIAxB+' +
          'GgoIAxAAGBMgaCgDIhUIDBICAQMaBWl0',
        'ZW1zGgZsb29rdXAiBQgKEgECIgIIAyIGCAsSAgQFIgIIByICCAQwAzoECABQADoI' +
          'CABQAFgFYgA6CggAEgIYAFAAWAI6CAgA',
        'UABYBWIAOggIACIAUABYBToKCAASAhgAUABYAkAASABYAWIFMS45LjkIjQEQACIC' +
          'AAwoPjAJgvQDA09SQxQ=',
      ].join(''),
      'base64',
    );
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    const nameMapping = [
      {
        names: ['items'],
        'field-id': 1,
        fields: [{ names: ['element'], 'field-id': 2 }],
      },
      {
        names: ['lookup'],
        'field-id': 3,
        fields: [
          { names: ['key'], 'field-id': 4 },
          { names: ['value'], 'field-id': 5 },
        ],
      },
    ];
    const expected = [
      { items: null, lookup: null },
      { items: [], lookup: new Map() },
      {
        items: [null, null],
        lookup: new Map([
          ['a', null],
          ['b', null],
        ]),
      },
    ];
    for (const [element, value] of [
      ['int', 'long'],
      ['unknown', 'long'],
      ['int', 'unknown'],
      ['unknown', 'unknown'],
    ]) {
      const schema = {
        'schema-id': 0,
        type: 'struct',
        fields: [
          {
            id: 1,
            name: 'items',
            required: false,
            type: {
              type: 'list',
              'element-id': 2,
              element,
              'element-required': false,
            },
          },
          {
            id: 3,
            name: 'lookup',
            required: false,
            type: {
              type: 'map',
              'key-id': 4,
              key: 'string',
              'value-id': 5,
              value,
              'value-required': false,
            },
          },
        ],
      };
      assert.deepEqual(
        [...decodeOrc(bytes, schema, { nameMapping })],
        expected,
      );
      assert.deepEqual(
        await Array.fromAsync(decodeOrcFile(source, schema, { nameMapping })),
        expected,
      );
    }
  },
);
