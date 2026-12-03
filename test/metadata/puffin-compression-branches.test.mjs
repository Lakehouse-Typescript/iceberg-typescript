import assert from 'node:assert/strict';
import test from 'node:test';
import {
  compressPuffin,
  decompressPuffin,
} from '../../dist/puffin/compression.js';

const magic = Buffer.from('28b52ffd', 'hex');

function block(size, type, last, data) {
  const header = Buffer.alloc(3);
  header.writeUIntLE((size << 3) | (type << 1) | Number(last), 0, 3);
  const payload = data ?? Buffer.alloc(type === 1 ? 1 : size);
  return Buffer.concat([header, payload]);
}

function frame(flags, size, blocks, checksum) {
  const parts = [magic, Buffer.of(flags)];
  if (!(flags & 0x20)) {
    parts.push(Buffer.of(0));
  }
  const dictionaryBytes = [0, 1, 2, 4][flags & 3];
  if (dictionaryBytes) {
    parts.push(Buffer.alloc(dictionaryBytes, 1));
  }
  const contentFlag = flags >>> 6;
  const width = contentFlag === 0 ? Number(Boolean(flags & 0x20)) :
    1 << contentFlag;
  if (width) {
    const encodedSize = width === 2 ? size - 256 : size;
    const contentSize = Buffer.alloc(width);
    if (width === 8) {
      contentSize.writeBigUInt64LE(BigInt(encodedSize));
    } else {
      contentSize.writeUIntLE(encodedSize, 0, width);
    }
    parts.push(contentSize);
  }
  parts.push(...blocks);
  if (flags & 4) {
    parts.push(checksum ?? Buffer.alloc(4));
  }
  return Buffer.concat(parts);
}

function expectCode(run, code) {
  assert.throws(run, (error) => error?.icebergCode === code);
}

test('compresses and decompresses Puffin payloads for each codec', () => {
  const input = Buffer.from('puffin statistics');
  assert.equal(compressPuffin(input, undefined), input);
  assert.deepEqual(decompressPuffin(input, undefined, input.length, 'blob'),
    input);
  expectCode(() => decompressPuffin(input, undefined, 1, 'blob'),
    'DATA_SIZE_LIMIT');
  expectCode(() => decompressPuffin(input, 'unknown', 100, 'blob'),
    'UNSUPPORTED_FEATURE');

  const lz4 = compressPuffin(input, 'lz4');
  assert.deepEqual(decompressPuffin(lz4, 'lz4', input.length, 'blob'), input);
  const zstd = compressPuffin(input, 'zstd');
  assert.deepEqual(decompressPuffin(zstd, 'zstd', input.length, 'blob'), input);
  expectCode(() => decompressPuffin(Buffer.concat([zstd, Buffer.of(0)]),
    'zstd', 100, 'blob'), 'CORRUPT_DATA');
});

test('reads Zstandard frame variants and enforces content size', () => {
  const emptyWide = frame(0xe0, 0, [block(0, 0, true)]);
  assert.deepEqual(decompressPuffin(emptyWide, 'zstd', 0, 'empty'),
    Buffer.alloc(0));

  const raw = Buffer.alloc(256, 0x61);
  const twoByteSize = frame(0x40, 256, [block(256, 0, true, raw)]);
  assert.deepEqual(decompressPuffin(twoByteSize, 'zstd', 256, 'raw'), raw);
  expectCode(() => decompressPuffin(twoByteSize, 'zstd', 255, 'raw'),
    'DATA_SIZE_LIMIT');

  const runLength = frame(0x20, 1, [block(1, 1, true, Buffer.of(0x41))]);
  assert.deepEqual(decompressPuffin(runLength, 'zstd', 1, 'rle'),
    Buffer.of(0x41));
  const multiBlock = frame(0x20, 2, [
    block(1, 0, false, Buffer.of(0x41)),
    block(1, 0, true, Buffer.of(0x42)),
  ]);
  assert.deepEqual(decompressPuffin(multiBlock, 'zstd', 2, 'blocks'),
    Buffer.from('AB'));
});

test('rejects malformed Zstandard frame headers, blocks, and payloads', () => {
  expectCode(() => decompressPuffin(Buffer.alloc(0), 'zstd', 100, 'short'),
    'CORRUPT_DATA');
  expectCode(() => decompressPuffin(Buffer.alloc(4), 'zstd', 100, 'short'),
    'CORRUPT_DATA');
  expectCode(() => decompressPuffin(Buffer.concat([
    Buffer.from('00000000', 'hex'), Buffer.of(0x20),
  ]), 'zstd', 100, 'magic'), 'CORRUPT_DATA');
  expectCode(() => decompressPuffin(Buffer.concat([magic, Buffer.of(0x28)]),
    'zstd', 100, 'flags'), 'CORRUPT_DATA');
  expectCode(() => decompressPuffin(Buffer.concat([magic, Buffer.of(0, 0)]),
    'zstd', 100, 'content size'), 'CORRUPT_DATA');
  expectCode(() => decompressPuffin(frame(0x20, 1, [block(0, 3, true)]),
    'zstd', 100, 'reserved'), 'CORRUPT_DATA');
  expectCode(() => decompressPuffin(frame(0x20, 1, [block(1, 2, true,
    Buffer.of(0xff))]), 'zstd', 100, 'compressed'), 'CORRUPT_DATA');
  expectCode(() => decompressPuffin(frame(0x24, 1, [
    block(1, 1, true, Buffer.of(0x41)),
  ]), 'zstd', 100, 'checksum'), 'CORRUPT_DATA');

  const withDictionary = frame(0x23, 1, [
    block(1, 1, true, Buffer.of(0x41)),
  ]);
  expectCode(() => decompressPuffin(withDictionary, 'zstd', 100, 'dictionary'),
    'CORRUPT_DATA');
});
