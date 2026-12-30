import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { compressSnappy } from '../../../dist/compression/snappy-compress.js';
import {
  decompressSnappy,
  decompressSnappyBounded,
} from '../../../dist/compression/snappy.js';
import { parquetCompressors } from '../../../dist/parquet/read/values/index.js';

test(
  'checks Snappy block lengths and decodes overlapping and distant copies',
  () => {
    const overlapping = Uint8Array.of(7, 8, 120, 97, 98, 1, 2);
    assert.deepEqual(
      decompressSnappy(overlapping, 7),
      Uint8Array.of(120, 97, 98, 97, 98, 97, 98),
    );
    const words = Uint8Array.of(13, 16, 120, 97, 98, 99, 100, 30, 4, 0);
    assert.equal(
      new TextDecoder().decode(decompressSnappy(words, 13)),
      'xabcdabcdabcd',
    );
    assert.deepEqual(
      decompressSnappy(Uint8Array.of(6, 0, 120, 18, 1, 0), 6),
      new Uint8Array(6).fill(120),
    );
    assert.throws(
      () => decompressSnappy(overlapping, 8),
      /Unexpected Snappy size/,
    );
    assert.deepEqual(
      decompressSnappyBounded(overlapping, 8),
      decompressSnappy(overlapping, 7),
    );
    assert.throws(
      () => decompressSnappyBounded(overlapping, 6),
      /exceeds the decoded byte limit/,
    );
    assert.throws(
      () => decompressSnappy(overlapping.subarray(0, -1), 7),
      /Truncated Snappy copy offset/,
    );
    assert.throws(
      () => decompressSnappy(Uint8Array.of(5, 1, 0), 5),
      /Invalid Snappy copy/,
    );
    assert.throws(
      () => decompressSnappy(Uint8Array.of(255, 255, 255, 255, 16), 0),
      /Invalid Snappy size/,
    );

    const literal = Buffer.alloc(70_000).map(
      (_, index) => (index * 13 + 7) & 255,
    );
    const size = literal.length + 64;
    const header = Buffer.from([
      (size & 127) | 128,
      ((size >>> 7) & 127) | 128,
      size >>> 14,
      62 << 2,
      0,
      0,
      0,
    ]);
    header.writeUIntLE(literal.length - 1, 4, 3);
    const copy = Buffer.alloc(5);
    copy[0] = (63 << 2) | 3;
    copy.writeUInt32LE(literal.length, 1);
    const block = Buffer.concat([header, literal, copy]);
    assert.deepEqual(
      decompressSnappy(block, size),
      new Uint8Array(Buffer.concat([literal, literal.subarray(0, 64)])),
    );
  },
);

test('compresses Snappy literals and copies across fragment boundaries', () => {
  // SHA-256 of the three outputs from snappyjs 0.7.0, in input order.
  const expected = [
    '709e80c88487a2411e1ee4dfb9f22a861492d20c4765150c0c794abd70f8147c',
    '71fad1878cbbc82b19225b559eb2249dd1f3dcff22b3a1448588607d105a329b',
    '40ab40841204b2113adfac3b07cbea63a0a9faca53789559ee4fba80cfffdc84',
    '7b1f128595f46cdca9eaa2e0c8dceae56bdd22ba107eefdd71007cdf2cb34519',
    '48befebbe83aa8956a498ebfa9e7bc058737ca7ca8d65a39fbae761222bcfd1c',
    '03ca30c716c969eb3cf20e4bb830df47ab848734428a82d3a7a3c38b558686a7',
    'fa1a2cfc8e42405008e819ee2dddc6a9916918b0a65d7f2593355540edc0572e',
    '8442249e698659995c87210806366bbd909e34c2c0ca7bf9f78cd86f8f9fa126',
    'a470d50d9793489d7a91fadff008a4dead9b1d90f9811f10c45288d7b79214f6',
    '308fe606f1dda3ea80eeeb06ff8d5931e90b46a7c17d00f101374166bc510f86',
    'b619bd07ee55428b9b0ab68bc08ef1e5091e729f41134bb348ebfcac4d823b49',
    '5a393168926ab7f2872a97ecfa38d85315568941ee66e7e5270d59ad77b73a3e',
    '5e056f4d9c2af44e7f754fcae442de816b4eff4df922dace07ac17984b4d633e',
  ];
  let random = 0x2481d8c3;
  const sizes = [
    0, 15, 16, 60, 61, 127, 128, 255, 256, 65_535, 65_536, 65_537, 131_073,
  ];
  for (const [index, size] of sizes.entries()) {
    const storage = new Uint8Array(size + 3);
    const sample = storage.subarray(3);
    for (let index = 0; index < size; index++) {
      random ^= random << 13;
      random ^= random >>> 17;
      random ^= random << 5;
      sample[index] = random;
    }
    const actual = createHash('sha256');
    for (const input of [
      sample,
      new Uint8Array(size),
      Uint8Array.from(sample, (_, index) => index % 3),
    ]) {
      const compressed = compressSnappy(input);
      actual.update(compressed);
      assert.deepEqual(decompressSnappy(compressed, size), input);
      assert.deepEqual(parquetCompressors.SNAPPY(compressed, size), input);
    }
    assert.equal(actual.digest('hex'), expected[index], `size ${size}`);
  }
});

test('Parquet Snappy decoding preserves truncation errors after a literal', () => {
  assert.throws(
    () => parquetCompressors.SNAPPY(Uint8Array.of(7, 8, 120, 97, 98, 1), 7),
    { icebergCode: 'CORRUPT_DATA', message: 'Truncated Snappy copy offset' },
  );
});
