import { IcebergError } from '../errors.js';
const prime1 = 0x9e3779b185ebca87n;
const prime2 = 0xc2b2ae3d27d4eb4fn;
const prime3 = 0x165667b19e3779f9n;
const prime4 = 0x85ebca77c2b2ae63n;
const prime5 = 0x27d4eb2f165667c5n;

function wrap(value: bigint): bigint {
  return BigInt.asUintN(64, value);
}

function rotate(value: bigint, bits: bigint): bigint {
  return wrap((value << bits) | (value >> (64n - bits)));
}

function mix(accumulator: bigint, lane: bigint): bigint {
  return wrap(rotate(wrap(accumulator + lane * prime2), 31n) * prime1);
}

function combine(hash: bigint, lane: bigint): bigint {
  return wrap((hash ^ mix(0n, lane)) * prime1 + prime4);
}

/** Parquet uses XXH64 with seed zero. */
export function parquetBloomHash(bytes: Uint8Array): bigint {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const length = bytes.byteLength;
  let offset = 0;
  let hash = prime5;
  if (length >= 32) {
    let a = wrap(prime1 + prime2);
    let b = prime2;
    let c = 0n;
    let d = wrap(-prime1);
    for (; offset + 32 <= length; offset += 32) {
      a = mix(a, view.getBigUint64(offset, true));
      b = mix(b, view.getBigUint64(offset + 8, true));
      c = mix(c, view.getBigUint64(offset + 16, true));
      d = mix(d, view.getBigUint64(offset + 24, true));
    }
    hash = wrap(
      rotate(a, 1n) + rotate(b, 7n) + rotate(c, 12n) + rotate(d, 18n),
    );
    hash = combine(combine(combine(combine(hash, a), b), c), d);
  }
  hash = wrap(hash + BigInt(length));
  for (; offset + 8 <= length; offset += 8) {
    hash = wrap(
      rotate(hash ^ mix(0n, view.getBigUint64(offset, true)), 27n) * prime1 +
        prime4,
    );
  }
  if (offset + 4 <= length) {
    hash = wrap(
      rotate(hash ^ wrap(BigInt(view.getUint32(offset, true)) * prime1), 23n) *
        prime2 +
        prime3,
    );
    offset += 4;
  }
  for (; offset < length; offset++) {
    hash = wrap(
      rotate(hash ^ wrap(BigInt(view.getUint8(offset)) * prime5), 11n) * prime1,
    );
  }
  hash = wrap((hash ^ (hash >> 33n)) * prime2);
  hash = wrap((hash ^ (hash >> 29n)) * prime3);
  return hash ^ (hash >> 32n);
}

const salts = [
  0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b,
  0x9efc4947, 0x5c6bfb31,
];

function blockOffset(words: Uint32Array, hash: bigint): number {
  const blocks = words.length / salts.length;
  return Number(((hash >> 32n) * BigInt(blocks)) >> 32n) * salts.length;
}

function wordAt<K extends keyof Uint32Array>(
  words: Uint32Array,
  index: K,
): Uint32Array[K] {
  return words[index];
}

export function insertParquetBloomHash(words: Uint32Array, hash: bigint): void {
  let offset = blockOffset(words, hash);
  const low = Number(hash & 0xffff_ffffn);
  for (const salt of salts) {
    const word = words[offset];
    if (word === undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid Parquet Bloom filter block',
      );
    }
    words[offset++] = word | (1 << (Math.imul(low, salt) >>> 27));
  }
}

export function containsParquetBloomHash(
  words: Uint32Array,
  hash: bigint,
): boolean {
  if (!words.length || words.length % salts.length !== 0) {
    return true;
  }
  let offset = blockOffset(words, hash);
  const low = Number(hash & 0xffff_ffffn);
  if (offset < 0 || offset + salts.length > words.length) {
    return true;
  }
  for (const salt of salts) {
    const word = wordAt(words, offset++);
    if ((word & (1 << (Math.imul(low, salt) >>> 27))) === 0) {
      return false;
    }
  }
  return true;
}
