import assert from 'node:assert/strict';
import test from 'node:test';
import {
  containsParquetBloomHash,
  insertParquetBloomHash,
  parquetBloomHash,
} from '../../dist/parquet/bloom-hash.js';

test('Parquet bloom hashes cover complete and malformed blocks', () => {
  const values = [
    Buffer.alloc(0),
    Buffer.from([1, 2, 3, 4]),
    Buffer.from([1, 2, 3, 4, 5, 6, 7, 8]),
    Buffer.alloc(32, 1),
    Buffer.alloc(40, 2),
  ];
  const hashes = values.map(parquetBloomHash);
  assert.ok(hashes.every((hash) => typeof hash === 'bigint'));

  const hash = hashes[2];
  assert.equal(typeof hash, 'bigint');
  const words = new Uint32Array(8);
  assert.equal(containsParquetBloomHash(words, hash), false);
  insertParquetBloomHash(words, hash);
  assert.equal(containsParquetBloomHash(words, hash), true);
  assert.equal(containsParquetBloomHash(new Uint32Array(), hash), true);
  assert.equal(containsParquetBloomHash(new Uint32Array(9), hash), true);
  assert.equal(
    containsParquetBloomHash(new Uint32Array(8), 1n << 64n),
    true,
  );
  assert.throws(
    () => insertParquetBloomHash(new Uint32Array(), hash),
    /Invalid Parquet Bloom filter block/,
  );
});
