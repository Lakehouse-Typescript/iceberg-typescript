import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decompressBzip2 } from '../../dist/compression/bzip2.js';
import { decompressXz } from '../../dist/compression/xz.js';

const plain =
  'Apache Iceberg manifest compression test: repeated blocks, 0123456789\n'
    .repeat(8);
const bzip2 = Buffer.from(
  [
    'QlpoOTFBWSZTWZApkbEAAFPdgAAQQAR/8CAgP+/cADAA2AY0xGEaYAAAxpiMI0wA',
    'AAVVTNTTRmhNMjTRtTNSIgMxmJjQYiQmLBaIi4XjAdxiPAyF4yFo4G4yCA0HscCA5',
    'iQrGwsExIUD8IDcQFQ1GopFYtEQuExUOw4GAxHUYCAmIikcqAsFQ/i7kinChISBTI2I',
  ].join(''),
  'base64',
);
const xz = Buffer.from(
  [
    '/Td6WFoAAATm1rRGBMBTsAQhARYAAAAAAAAAAMeRgzTgAi8AS10AIJwIJkzkJg8f5',
    'StsJtsFmf28h4e/DRB3XJhggyIgENq77gOjeds6zcZTLNGg0bk/TujA5EZYBxPhxl',
    '+/8QXvNgtpbZkvcOa66SAAAABylkkD3sMwQAABb7AEAAAAEfZSpbHEZ/sCAAAAAARZWg==',
  ].join(''),
  'base64',
);

test('Bzip2 decoder restores a complete manifest block', () => {
  assert.equal(decompressBzip2(bzip2, 1024).toString(), plain);
  assert.throws(
    () => decompressBzip2(bzip2, 32),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
});

test('Bzip2 decoder rejects malformed and randomized streams', () => {
  assert.throws(
    () => decompressBzip2(Buffer.from('bad stream'), 1024),
    { icebergCode: 'CORRUPT_DATA' },
  );
  const randomized = Buffer.from(bzip2);
  randomized[14] |= 0x80;
  assert.throws(
    () => decompressBzip2(randomized, 1024),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
});

test('XZ decoder supports checksummed and concatenated LZMA2 streams', () => {
  assert.equal(decompressXz(xz, 1024).toString(), plain);
  assert.equal(decompressXz(Buffer.concat([xz, xz]), 2048).toString(),
    plain + plain);
  assert.throws(
    () => decompressXz(xz, 32),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
});

test('XZ decoder rejects malformed headers and stream checksums', () => {
  assert.throws(
    () => decompressXz(Buffer.from('bad stream'), 1024),
    { icebergCode: 'CORRUPT_DATA' },
  );
  const corrupted = Buffer.from(xz);
  corrupted[corrupted.length - 8] ^= 0xff;
  assert.throws(
    () => decompressXz(corrupted, 1024),
    { icebergCode: 'CORRUPT_DATA' },
  );
});
