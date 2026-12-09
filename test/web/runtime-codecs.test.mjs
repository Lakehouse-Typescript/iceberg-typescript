import assert from 'node:assert/strict';
import {
  brotliCompressSync as nodeBrotliCompressSync,
  crc32 as nodeCrc32,
} from 'node:zlib';
import { test } from 'node:test';
import {
  createCipheriv,
  createDecipheriv,
  createHash,
  getCiphers,
} from '../../dist/web/crypto/crypto.js';
import {
  brotliCompressSync,
  brotliDecompressSync,
  crc32,
  deflateRawSync,
  gunzipSync,
  gzipSync,
  inflateRawSync,
  zstdCompressSync,
  zstdDecompressSync,
} from '../../dist/web/codecs/zlib.js';
import {
  createRequire,
  endianness,
  fileURLToPath,
  isAscii,
  isMarkedAsUntransferable,
  isUtf8,
  pathToFileURL,
  types,
} from '../../dist/web/runtime/node-api.js';

const input = Buffer.from('Iceberg metadata codec round trip '.repeat(80));

test('computes CRC-32 across aligned blocks, tails, offsets, and seeds', () => {
  const backing = Uint8Array.from(
    { length: 100 },
    (_, index) => (index * 31) % 256,
  );
  const bytes = backing.subarray(3, 70);

  assert.equal(crc32(bytes), nodeCrc32(bytes));
  assert.equal(crc32(bytes, 0x1234_5678), nodeCrc32(bytes, 0x1234_5678));
  assert.equal(crc32(bytes.subarray(0, 17)), nodeCrc32(bytes.subarray(0, 17)));
});

test('covers web-compatible Node API shims', () => {
  assert.ok(['LE', 'BE'].includes(endianness()));
  assert.equal(isMarkedAsUntransferable(), false);
  assert.equal(isAscii(Uint8Array.of(0, 127)), true);
  assert.equal(isAscii(Uint8Array.of(128)), false);
  assert.equal(isUtf8(Buffer.from('iceberg')), true);
  assert.equal(isUtf8(Uint8Array.of(0xc3, 0x28)), false);
  assert.equal(types.isMap(new Map()), true);
  assert.equal(types.isMap({}), false);
  assert.equal(types.isUint8Array(Uint8Array.of(1)), true);
  assert.equal(types.isUint8Array([]), false);
  assert.equal(types.isProxy({}), true);
  assert.throws(() => createRequire()('node:fs'), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.equal(fileURLToPath('file:///tmp/a%20b'), '/tmp/a b');
  assert.equal(fileURLToPath(new URL('file:///tmp/a')), '/tmp/a');
  for (const value of [
    'https://example.test/file',
    'file://example.test/file',
    'file:///tmp/a%2fb',
  ]) {
    assert.throws(() => fileURLToPath(value), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  assert.equal(pathToFileURL('/tmp/a b/').href, 'file:///tmp/a%20b/');
});

test('hashes strings and bytes and rejects unsupported digests', () => {
  const hash = createHash('sha256');
  hash.update('ice').update(Buffer.from('berg'));
  assert.equal(
    hash.digest('hex'),
    '3df2151b4a7a502b64c48670c9b276cd1a5008f09c5864bb902ef38626e5ddba',
  );
  assert.equal(createHash('sha256').update('iceberg').digest().length, 32);
  assert.throws(() => createHash('sha1'), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
});

test('rejects invalid AES parameters and missing GCM authentication tags', () => {
  const key = Buffer.alloc(16);
  const iv = Buffer.alloc(12);
  assert.deepEqual(getCiphers(), [
    'aes-128-gcm', 'aes-192-gcm', 'aes-256-gcm',
    'aes-128-ctr', 'aes-192-ctr', 'aes-256-ctr',
  ]);
  assert.throws(() => createCipheriv('aes-128-cbc', key, iv), {
    icebergCode: 'ENCRYPTION_FAILED',
  });
  assert.throws(() => createCipheriv('aes-256-gcm', key, iv), {
    icebergCode: 'ENCRYPTION_FAILED',
  });
  assert.throws(() => createCipheriv('aes-128-gcm', key, Buffer.alloc(16)), {
    icebergCode: 'ENCRYPTION_FAILED',
  });
  assert.throws(() => createCipheriv('aes-128-gcm', key, iv).getAuthTag(), {
    icebergCode: 'INVALID_OPERATION',
  });
  assert.throws(
    () => createDecipheriv('aes-128-gcm', key, iv).update(Buffer.alloc(0)),
    { icebergCode: 'ENCRYPTION_FAILED' },
  );
});

test('round-trips gzip and raw deflate data with size limits', () => {
  const gzip = gzipSync(input, { level: 1 });
  const raw = deflateRawSync(input, { level: 1 });
  assert.deepEqual(gunzipSync(gzip), input);
  assert.deepEqual(inflateRawSync(raw), input);
  assert.throws(() => gunzipSync(gzip, { maxOutputLength: 1 }));
  assert.throws(() => inflateRawSync(raw, { maxOutputLength: 1 }));
});

test('round-trips Zstandard and enforces the requested output size', () => {
  const frame = zstdCompressSync(input, { params: { 100: 5 } });
  assert.deepEqual(zstdDecompressSync(frame), input);
  assert.throws(() => zstdDecompressSync(frame, { maxOutputLength: 1 }), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  assert.throws(() => zstdDecompressSync(frame, { maxOutputLength: -1 }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('decompresses Brotli within limits and rejects web compression', () => {
  const frame = nodeBrotliCompressSync(input);
  assert.deepEqual(
    brotliDecompressSync(frame, { maxOutputLength: input.length }),
    input,
  );
  assert.throws(() => brotliCompressSync(input), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
});
