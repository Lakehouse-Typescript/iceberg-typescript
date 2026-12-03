import assert from 'node:assert/strict';
import { constants, zstdCompressSync } from 'node:zlib';
import test from 'node:test';
import { decompressZstd } from '../../dist/web/zstd/index.js';
import { ZstdInput } from '../../dist/web/zstd/bits.js';
import { ZstdLiterals } from '../../dist/web/zstd/literals.js';

function nativeFrame(bytes, level, checksum, includeSize = true) {
  return zstdCompressSync(bytes, {
    params: {
      [constants.ZSTD_c_compressionLevel]: level,
      [constants.ZSTD_c_checksumFlag]: Number(checksum),
      [constants.ZSTD_c_contentSizeFlag]: Number(includeSize),
    },
  });
}

test('browser Zstandard decodes native compressed blocks and history', () => {
  const text = Buffer.from('view click purchase refund '.repeat(14_000));
  let seed = 52;
  const biased = Buffer.alloc(192 * 1024);
  for (let i = 0; i < biased.length; i++) {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    biased[i] = (seed & 7) === 0 ? seed >>> 8 : seed & 31;
  }
  for (const bytes of [text, biased, Buffer.concat([biased, biased])]) {
    for (const level of [1, 3, 15]) {
      const frame = nativeFrame(bytes, level, true);
      const envelope = Buffer.concat([Buffer.of(9), frame, Buffer.of(11)]);
      assert.deepEqual(
        decompressZstd(envelope.subarray(1, -1), bytes.length),
        bytes,
      );
    }
  }
});

test('Zstandard checks concatenated frames, limits and checksums', () => {
  const first = Buffer.from('native frame '.repeat(3_000));
  const second = Buffer.from('second frame '.repeat(2_000));
  const firstFrame = nativeFrame(first, 3, false, false);
  const secondFrame = nativeFrame(second, 3, true);
  const skip = Buffer.of(0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 5, 6, 7);
  const frames = Buffer.concat([firstFrame, skip, secondFrame]);
  const length = first.length + second.length;
  assert.deepEqual(
    decompressZstd(frames, length),
    Buffer.concat([first, second]),
  );
  assert.throws(() => decompressZstd(frames, length - 1), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  assert.throws(() => decompressZstd(firstFrame, first.length - 1), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  assert.throws(() => decompressZstd(frames.subarray(0, -5), length), {
    icebergCode: 'CORRUPT_DATA',
  });
  frames[frames.length - 1] ^= 1;
  assert.throws(() => decompressZstd(frames, length), {
    icebergCode: 'CORRUPT_DATA',
    message: /Zstandard content checksum/,
  });
});

function literalsHeader(type, format, size, payloadLength) {
  if (type < 2) {
    if (format & 1) {
      return (size << 4) | (format << 2) | type;
    }
    return (size << 3) | ((format & 1) << 2) | type;
  }
  let payloadShift = 14;
  if (format === 2) {
    payloadShift += 4;
  } else if (format === 3) {
    payloadShift += 8;
  }
  return (payloadLength << payloadShift) | (size << 4) | (format << 2) | type;
}

function literalsHeaderWidth(type, format) {
  if (type < 2) {
    switch (format) {
      case 0:
      case 2:
        return 1;
      case 1:
        return 2;
      default:
        return 3;
    }
  }
  switch (format) {
    case 0:
    case 1:
      return 3;
    case 2:
      return 4;
    default:
      return 5;
  }
}

function literalsInput(type, format, size, payload) {
  const header = literalsHeader(type, format, size, payload.length);
  const width = literalsHeaderWidth(type, format);
  return new ZstdInput(Uint8Array.from([
    ...Array.from({ length: width }, (_, i) => (header >>> (8 * i)) & 255),
    ...payload,
  ]));
}

test('Zstandard reads raw and repeated literals across header formats', () => {
  for (const [format, size] of [[0, 5], [2, 23], [1, 257], [3, 4097]]) {
    const expected = Uint8Array.from({ length: size }, (_, i) => i & 255);
    const raw = new ZstdLiterals().read(
      literalsInput(0, format, size, expected), size,
    );
    assert.deepEqual(raw, expected);

    const repeated = new ZstdLiterals().read(
      literalsInput(1, format, size, Uint8Array.of(0x5a)), size,
    );
    assert.deepEqual(repeated, new Uint8Array(size).fill(0x5a));
  }

  assert.throws(() => new ZstdLiterals().read(
    literalsInput(0, 0, 5, Uint8Array.of(1, 2, 3, 4, 5)), 4,
  ), { icebergCode: 'CORRUPT_DATA', message: /exceed the block size/ });
});

test('Zstandard rejects treeless literals before a Huffman tree exists', () => {
  assert.throws(() => new ZstdLiterals().read(
    literalsInput(3, 0, 1, Uint8Array.of(0)), 1,
  ), {
    icebergCode: 'CORRUPT_DATA',
    message: /Missing previous Zstandard Huffman tree/,
  });
});

test('Zstandard decodes single-stream Huffman literals', () => {
  const literals = new ZstdLiterals();
  assert.deepEqual(
    literals.read(
      literalsInput(2, 0, 1, Uint8Array.of(0x82, 0x11, 0x00, 0x04)), 1,
    ),
    Uint8Array.of(0),
  );
  assert.throws(() => literals.read(
    literalsInput(3, 1, 2, new Uint8Array(6)), 2,
  ), {
    icebergCode: 'CORRUPT_DATA',
    message: /Invalid Zstandard Huffman stream sizes/,
  });
});

test('Zstandard rejects impossible Huffman weights and empty trees', () => {
  for (const [weights, message] of [
    [Uint8Array.of(0x80, 0x00), /Invalid Zstandard Huffman tree/],
    [Uint8Array.of(0x80, 0xc0), /Invalid Zstandard Huffman weight/],
    [Uint8Array.of(0x80, 0x20), /Invalid Zstandard Huffman tree/],
  ]) {
    assert.throws(() => new ZstdLiterals().read(
      literalsInput(2, 0, 1, weights), 1,
    ), { icebergCode: 'CORRUPT_DATA', message });
  }
});

test('Zstandard rejects truncated and unconsumed Huffman bits', () => {
  for (const [bits, message] of [
    [0x01, /Truncated Zstandard bitstream/],
    [0x0c, /Unconsumed bits in Zstandard bitstream/],
  ]) {
    assert.throws(() => new ZstdLiterals().read(
      literalsInput(2, 0, 1, Uint8Array.of(0x82, 0x11, 0x00, bits)), 1,
    ), { icebergCode: 'CORRUPT_DATA', message });
  }
});
