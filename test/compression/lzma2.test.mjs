import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeLzma2 } from '../../dist/compression/lzma2.js';

function decodeError(input, outputSize) {
  assert.throws(
    () => decodeLzma2(Buffer.from(input), Buffer.alloc(outputSize), 4096),
    { icebergCode: 'CORRUPT_DATA' },
  );
}

test('LZMA2 copies reset and continuation uncompressed chunks', () => {
  const output = Buffer.alloc(4);
  decodeLzma2(
    Buffer.from([1, 0, 2, 0x61, 0x62, 0x63, 2, 0, 0, 0x64, 0]),
    output,
    4096,
  );
  assert.equal(output.toString(), 'abcd');
});

test('LZMA2 rejects malformed chunk boundaries and resets', () => {
  const cases = [
    [[1], 1],
    [[1, 0, 0, 0x22, 3, 0, 0], 2],
    [[1, 0, 1], 1],
    [[1, 0, 1, 0x61], 2],
    [[1, 0, 0, 0x22, 0x80, 0, 0], 2],
    [[1, 0, 0, 0x22, 0xe0, 0, 0, 0, 0], 2],
    [[1, 0, 0, 0x22, 0xe0, 0, 0, 0, 0, 0x5d], 2],
    [[1, 0, 0, 0x22, 0xe0, 0, 0, 0, 0, 0xff, 0], 2],
    [[1, 0, 0, 0x22, 0xe0, 0, 0, 0, 0, 0x5d, 0], 2],
    [[1, 0, 0, 0x61], 1],
    [[1, 0, 0, 0x61, 0], 2],
    [[1, 0, 0, 0x61, 0, 0], 1],
    [[0xe0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0], 1],
    [[0xe0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0], 1],
  ];
  for (const [input, outputSize] of cases) {
    decodeError(input, outputSize);
  }
});
