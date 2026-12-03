import { LONG_MAX } from '../metadata/schema/values.js';
const c1 = 0x87c37b91114253d5n;
const c2 = 0x4cf5ad432745937fn;
const seed = 9001n;
const nominalEntries = 4096;
const alpha = nominalEntries / (nominalEntries + 1);

function uint64(value: bigint): bigint {
  return BigInt.asUintN(64, value);
}

function rotate(value: bigint, shift: bigint): bigint {
  return uint64((value << shift) | (value >> (64n - shift)));
}

function avalanche(value: bigint): bigint {
  value = uint64((value ^ (value >> 33n)) * 0xff51afd7ed558ccdn);
  value = uint64((value ^ (value >> 33n)) * 0xc4ceb9fe1a85ec53n);
  return value ^ (value >> 33n);
}

function tailWord(bytes: Buffer, start: number, end: number): bigint {
  let word = 0n;
  for (let byteIndex = end - 1; byteIndex >= start; byteIndex--) {
    word = (word << 8n) | BigInt(bytes.readUInt8(byteIndex));
  }
  return word;
}

// Low 64 bits of MurmurHash3 x64_128, as used by Apache DataSketches.
function murmur128Low(bytes: Buffer, hashSeed: bigint): bigint {
  const mixFirst = (key: bigint) => uint64(rotate(uint64(key * c1), 31n) * c2);
  const mixSecond = (key: bigint) => uint64(rotate(uint64(key * c2), 33n) * c1);
  let first = hashSeed;
  let second = hashSeed;
  let offset = 0;
  for (; offset + 16 <= bytes.length; offset += 16) {
    first = uint64(
      (rotate(first ^ mixFirst(bytes.readBigUInt64LE(offset)), 27n) + second) *
        5n +
        0x52dce729n,
    );
    second = uint64(
      (rotate(second ^ mixSecond(bytes.readBigUInt64LE(offset + 8)), 31n) +
        first) *
        5n +
        0x38495ab5n,
    );
  }
  const length = BigInt(bytes.length);
  first ^=
    mixFirst(tailWord(bytes, offset, Math.min(bytes.length, offset + 8))) ^
    length;
  second ^= mixSecond(tailWord(bytes, offset + 8, bytes.length)) ^ length;
  first = uint64(first + second);
  second = uint64(second + first);
  return uint64(avalanche(first) + avalanche(second));
}

const seedBytes = Buffer.alloc(8);
seedBytes.writeBigUInt64LE(seed);
const seedHash = Number(murmur128Low(seedBytes, 0n) & 0xffffn);

function estimateCompactV3(
  data: Buffer,
  words: number,
  flags: number,
  bigEndian: boolean,
  empty: boolean,
): bigint | undefined {
  if (empty) {
    return words === 1 && data.length === 8 ? 0n : undefined;
  }
  if (words === 1) {
    return data.length === 16 && (flags & 16) !== 0 ? 1n : undefined;
  }
  if ((words !== 2 && words !== 3) || data.length < words * 8) {
    return;
  }
  const retained = bigEndian ? data.readInt32BE(8) : data.readInt32LE(8);
  if (retained < 0 || data.length !== (words + retained) * 8) {
    return;
  }
  let theta: bigint;
  if (words === 3) {
    if (bigEndian) {
      theta = data.readBigUInt64BE(16);
    } else {
      theta = data.readBigUInt64LE(16);
    }
  } else {
    theta = LONG_MAX;
  }
  if (theta === 0n || theta > LONG_MAX) {
    return;
  }
  return (BigInt(retained) * LONG_MAX) / theta;
}

function estimateCompactV4(
  data: Buffer,
  words: number,
  flags: number,
  empty: boolean,
): bigint | undefined {
  if (empty || (flags & 16) === 0 || (words !== 1 && words !== 2)) {
    return;
  }
  const entryBits = data.readUInt8(3);
  const countBytes = data.readUInt8(4);
  const countOffset = words * 8;
  if (
    entryBits < 1 ||
    entryBits > 63 ||
    countBytes < 1 ||
    countBytes > 4 ||
    data.length < countOffset + countBytes
  ) {
    return;
  }
  const retained = data.readUIntLE(countOffset, countBytes);
  if (
    retained === 0 ||
    retained > 0x7fffffff ||
    data.length !==
      countOffset + countBytes + Math.ceil((entryBits * retained) / 8)
  ) {
    return;
  }
  const theta = words === 2 ? data.readBigUInt64LE(8) : LONG_MAX;
  if (theta === 0n || theta > LONG_MAX) {
    return;
  }
  return (BigInt(retained) * LONG_MAX) / theta;
}

/** Read the cardinality estimate without materializing the compact hash set. */
export function compactThetaEstimate(input: Uint8Array): bigint | undefined {
  const data = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  if (data.length < 8 || data.readUInt8(2) !== 3) {
    return;
  }
  const words = data.readUInt8(0) & 63;
  const version = data.readUInt8(1);
  const flags = data.readUInt8(5);
  if ((flags & 8) === 0) {
    return;
  }
  const bigEndian = (flags & 1) !== 0;
  const empty = (flags & 4) !== 0;
  if ((version !== 3 && version !== 4) || (version === 4 && bigEndian)) {
    return;
  }
  if (
    !empty &&
    (bigEndian ? data.readUInt16BE(6) : data.readUInt16LE(6)) !== seedHash
  ) {
    return;
  }
  return version === 3
    ? estimateCompactV3(data, words, flags, bigEndian, empty)
    : estimateCompactV4(data, words, flags, empty);
}

export class AlphaThetaSketch {
  private readonly hashes = new Set<bigint>();
  private theta = LONG_MAX;
  private pruneAt = nominalEntries * 2;

  update(input: Uint8Array): void {
    // DataSketches' byte-array update skips empty input.
    if (input.length === 0) {
      return;
    }
    const buffer = Buffer.from(
      input.buffer,
      input.byteOffset,
      input.byteLength,
    );
    const hash = murmur128Low(buffer, seed) >> 1n;
    if (hash === 0n || hash >= this.theta || this.hashes.has(hash)) {
      return;
    }
    this.hashes.add(hash);
    if (this.hashes.size > nominalEntries || this.theta < LONG_MAX) {
      this.theta = BigInt(Math.trunc(Number(this.theta) * alpha));
    }
    if (this.hashes.size >= this.pruneAt) {
      for (const value of this.hashes) {
        if (value >= this.theta) {
          this.hashes.delete(value);
        }
      }
      this.pruneAt = Math.max(nominalEntries * 2, this.hashes.size * 2);
    }
  }

  compact(): { data: Buffer; estimate: bigint } {
    const retained = [...this.hashes]
      .filter((hash) => hash < this.theta)
      .sort((a, b) => (a < b ? -1 : 1));
    const sampled = this.theta < LONG_MAX;
    const empty = !sampled && retained.length === 0;
    const single = !sampled && retained.length === 1;
    let words: 1 | 2 | 3;
    if (sampled) {
      words = 3;
    } else if (retained.length > 1) {
      words = 2;
    } else {
      words = 1;
    }
    const data = Buffer.alloc((words + retained.length) * 8);
    data[0] = words;
    data[1] = 3; // Serialization version.
    data[2] = 3; // Compact sketch family.
    data[5] = 0x1a | (empty ? 4 : 0) | (single ? 32 : 0);
    if (!empty) {
      data.writeUInt16LE(seedHash, 6);
    }
    if (words > 1) {
      data.writeUInt32LE(retained.length, 8);
      data.writeFloatLE(1, 12);
    }
    if (sampled) {
      data.writeBigUInt64LE(this.theta, 16);
    }
    retained.forEach((hash, index) =>
      data.writeBigUInt64LE(hash, (words + index) * 8),
    );
    const estimate = BigInt(
      Math.trunc(retained.length * (Number(LONG_MAX) / Number(this.theta))),
    );
    return { data, estimate: estimate > LONG_MAX ? LONG_MAX : estimate };
  }
}
