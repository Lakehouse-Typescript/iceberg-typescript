import assert from 'node:assert/strict';
import { zstdDecompressSync } from 'node:zlib';
import test from 'node:test';
import { compressZstd } from 'iceberg-typescript/zstd';
import { decompressZstd } from '../../dist/web/zstd/index.js';

const blockSize = 128 * 1024;

test('Zstandard validates levels and respects input views', () => {
  const input = Buffer.from([5, 6, 7, 8]).subarray(1, 3);
  assert.deepEqual(zstdDecompressSync(compressZstd(input)), Buffer.of(6, 7));
  for (const level of [NaN, Infinity, 3.5, 23, -131073]) {
    assert.throws(() => compressZstd(input, level), {
      name: 'RangeError',
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
});

function checkFrame(input, level) {
  const frame = compressZstd(input, level);
  assert.equal(frame.buffer.resizable, false);
  assert.deepEqual(zstdDecompressSync(frame), input);
  assert.deepEqual(decompressZstd(frame, input.length), input);
  return frame;
}

function regressionInput(seed) {
  function random() {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed / 2 ** 32;
  }
  const alphabet = 'viewclickpurchaserefund';
  const length = 1 + Math.floor(random() * 40_000);
  return Buffer.from(Uint8Array.from({ length }, () =>
    alphabet.charCodeAt(Math.floor(random() * 23))));
}

test(
  'browser Zstandard preserves bytes that its previous encoder corrupted',
  () => {
    for (const seed of [2, 8, 14]) {
      const input = regressionInput(seed);
      const frame = checkFrame(input, 3);
      assert(frame.length < input.length);
    }
  },
);

test('browser Zstandard encodes long literals and match distances', () => {
  const literal = Buffer.alloc(64 * 1024);
  let seed = 139;
  for (let i = 0; i < literal.length; i++) {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    literal[i] = seed;
  }
  const input = Buffer.concat([literal, literal]);
  const frame = checkFrame(input, 3);
  assert(frame.length < input.length * 0.6);
});

test('browser Zstandard writes raw, run-length, and compressed blocks', () => {
  const random = regressionInput(11);
  const repeated = Buffer.from('signed-long-and-event-name\0'.repeat(8000));
  const mixed = Buffer.concat([Buffer.alloc(blockSize, 5), repeated, random]);
  for (const input of [
    Buffer.alloc(0),
    Buffer.of(3),
    Buffer.alloc(blockSize - 1, 5),
    Buffer.alloc(blockSize, 5),
    Buffer.alloc(blockSize + 1, 5),
    mixed,
  ]) {
    for (const level of [0, 1, 3, 6, 22]) {
      checkFrame(input, level);
    }
  }

  assert(checkFrame(mixed, 3).length < mixed.length / 4);
  assert.equal((checkFrame(repeated, 0)[10] >>> 1) & 3, 0);
  const runs = checkFrame(Buffer.alloc(blockSize + 32, 5), 3);
  const view = new DataView(runs.buffer, runs.byteOffset, runs.length);
  const first = view.getUint16(10, true) | ((runs[12] ?? 0) << 16);
  assert.equal((first >>> 1) & 3, 2);
  assert.equal(((runs[13 + (first >>> 3)] ?? 0) >>> 1) & 3, 1);
  assert.equal((checkFrame(repeated, 3)[10] >>> 1) & 3, 2);
});
