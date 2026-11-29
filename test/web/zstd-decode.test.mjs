import assert from 'node:assert/strict';
import { constants, zstdCompressSync } from 'node:zlib';
import test from 'node:test';
import { decompressZstd } from '../../dist/web/zstd.js';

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
