import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeHadoopLz4,
  decodeLz4Frame,
  encodeHadoopLz4,
  encodeLz4Block,
  encodeLz4Frame,
  lz4Block,
  lz4BlockInto,
} from '../../dist/compression/lz4.js';

function u32be(value) {
  const bytes = Buffer.alloc(4);
  bytes.writeUInt32BE(value);
  return bytes;
}

const prime1 = 0x9e3779b1;
const prime2 = 0x85ebca77;
const prime3 = 0xc2b2ae3d;
const prime4 = 0x27d4eb2f;
const prime5 = 0x165667b1;

function rotate(value, bits) {
  return (value << bits) | (value >>> (32 - bits));
}

function hashLane(lane, word) {
  return Math.imul(rotate(lane + Math.imul(word, prime2), 13), prime1);
}

function xxhash32(input) {
  let offset = 0;
  let hash = prime5;
  if (input.length >= 16) {
    let lane1 = prime1 + prime2;
    let lane2 = prime2;
    let lane3 = 0;
    let lane4 = -prime1;
    do {
      lane1 = hashLane(lane1, input.readUInt32LE(offset));
      lane2 = hashLane(lane2, input.readUInt32LE(offset + 4));
      lane3 = hashLane(lane3, input.readUInt32LE(offset + 8));
      lane4 = hashLane(lane4, input.readUInt32LE(offset + 12));
      offset += 16;
    } while (input.length - offset >= 16);
    hash = rotate(lane1, 1) + rotate(lane2, 7) +
      rotate(lane3, 12) + rotate(lane4, 18);
  }
  hash += input.length;
  while (input.length - offset >= 4) {
    hash = Math.imul(
      rotate(hash + Math.imul(input.readUInt32LE(offset), prime3), 17),
      prime4,
    );
    offset += 4;
  }
  while (offset < input.length) {
    hash = Math.imul(
      rotate(hash + Math.imul(input.readUInt8(offset++), prime5), 11),
      prime1,
    );
  }
  hash = Math.imul(hash ^ (hash >>> 15), prime2);
  hash = Math.imul(hash ^ (hash >>> 13), prime3);
  return (hash ^ (hash >>> 16)) >>> 0;
}

function frameBytes({ content, blocks, flags = 0x68, descriptor = 0x40 }) {
  const header = Buffer.alloc(15);
  header.writeUInt32LE(0x184d2204);
  header[4] = flags;
  header[5] = descriptor;
  header.writeBigUInt64LE(BigInt(content.length), 6);
  header[14] = (xxhash32(header.subarray(4, 14)) >>> 8) & 255;
  const parts = [header];
  for (const block of blocks) {
    const length = Buffer.alloc(4);
    length.writeUInt32LE(
      block.data.length + (block.raw ? 0x80000000 : 0),
    );
    parts.push(length, block.data);
    if (flags & 0x10) {
      const checksum = Buffer.alloc(4);
      checksum.writeUInt32LE(xxhash32(block.data));
      parts.push(checksum);
    }
  }
  parts.push(Buffer.alloc(4));
  if (flags & 0x04) {
    const checksum = Buffer.alloc(4);
    checksum.writeUInt32LE(xxhash32(content));
    parts.push(checksum);
  }
  return Buffer.concat(parts);
}

test('round trips raw, compressed, and extended LZ4 blocks', () => {
  const inputs = [
    Buffer.alloc(0),
    Buffer.from('short literal block'),
    Buffer.from(Array.from({ length: 300 }, (_, i) => (i * 73 + i * i) & 255)),
    Buffer.from('overlapping match data '.repeat(400)),
  ];
  for (const input of inputs) {
    const compressed = encodeLz4Block(input);
    assert.deepEqual(lz4Block(compressed, input.length), input);
    const output = Buffer.alloc(input.length + 4);
    assert.equal(lz4BlockInto(compressed, output, input.length), input.length);
    assert.deepEqual(output.subarray(0, input.length), input);
  }

  const extendedLiterals = Buffer.concat([
    Buffer.from([0xf0, 0xff, 30]), Buffer.alloc(300, 0x61),
  ]);
  assert.deepEqual(lz4Block(extendedLiterals, 300), Buffer.alloc(300, 'a'));
  assert.throws(() => lz4Block(extendedLiterals, 299), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });

  const extendedMatch = Buffer.from([0x1f, 0x41, 1, 0, 0xff, 10]);
  assert.deepEqual(lz4Block(extendedMatch, 285), Buffer.alloc(285, 'A'));
});

test('rejects truncated, oversized, and invalid LZ4 block sequences', () => {
  assert.throws(() => lz4Block(Buffer.from([0xf0, 0xff]), 300), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => lz4Block(Buffer.from([0x20, 0x41]), 2), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => lz4Block(Buffer.from([0x10, 0x41]), 0), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  assert.throws(() => lz4Block(Buffer.from([0, 0, 0]), 4), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => lz4Block(Buffer.from([0x10, 0x41, 2, 0]), 5), {
    icebergCode: 'CORRUPT_DATA',
  });

  const output = Buffer.alloc(1);
  assert.equal(lz4BlockInto(Buffer.from([0x10, 0x41]), output, 8), 1);
  assert.deepEqual(output, Buffer.from('A'));
});

test('round trips LZ4 frames across raw, compressed, and multiple blocks', () => {
  const inputs = [
    Buffer.alloc(0),
    Buffer.from('plain block content'),
    Buffer.from('compressed block content '.repeat(900)),
    Buffer.alloc(70_000, 0x61),
  ];
  for (const input of inputs) {
    const frame = encodeLz4Frame(input);
    assert.deepEqual(decodeLz4Frame(frame, input.length), input);
  }
  const input = Buffer.from('limited frame');
  assert.throws(() => decodeLz4Frame(encodeLz4Frame(input), input.length - 1), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
});

test('rejects malformed LZ4 frame headers and blocks', () => {
  const frame = encodeLz4Frame(Buffer.from('frame'));
  assert.throws(() => decodeLz4Frame(Buffer.alloc(3), 10), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badMagic = Buffer.from(frame);
  badMagic[0] = 0;
  assert.throws(() => decodeLz4Frame(badMagic, 10), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badDescriptor = Buffer.from(frame);
  badDescriptor[5] = 0x8f;
  assert.throws(() => decodeLz4Frame(badDescriptor, 10), {
    icebergCode: 'CORRUPT_DATA',
  });

  const noContentSize = Buffer.from(frame);
  noContentSize[4] = 0x60;
  assert.throws(() => decodeLz4Frame(noContentSize, 10), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });

  const externalDictionary = Buffer.from(frame);
  externalDictionary[4] |= 0x01;
  assert.throws(() => decodeLz4Frame(externalDictionary, 10), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });

  const badHeaderChecksum = Buffer.from(frame);
  badHeaderChecksum[14] ^= 0xff;
  assert.throws(() => decodeLz4Frame(badHeaderChecksum, 10), {
    icebergCode: 'CORRUPT_DATA',
  });

  const trailing = Buffer.concat([frame, Buffer.of(1)]);
  assert.throws(() => decodeLz4Frame(trailing, 10), {
    icebergCode: 'CORRUPT_DATA',
  });

  const emptyFrame = encodeLz4Frame(Buffer.alloc(0));
  const oversizedBlock = u32be(65_537);
  assert.throws(() => decodeLz4Frame(Buffer.concat([
    emptyFrame.subarray(0, 15), oversizedBlock, emptyFrame.subarray(15),
  ]), 0), { icebergCode: 'CORRUPT_DATA' });

  const rawBlock = Buffer.alloc(4);
  rawBlock.writeUInt32LE(0x8000_0001);
  assert.throws(() => decodeLz4Frame(Buffer.concat([
    emptyFrame.subarray(0, 15), rawBlock, Buffer.of(0x41),
    emptyFrame.subarray(15),
  ]), 0), { icebergCode: 'CORRUPT_DATA' });
});

test('checks block and content checksums and supports linked frames', () => {
  const content = Buffer.from('checksummed LZ4 content '.repeat(12));
  const block = { raw: true, data: content };
  const checksummed = frameBytes({ content, blocks: [block], flags: 0x7c });
  assert.deepEqual(decodeLz4Frame(checksummed, content.length), content);

  const badBlock = Buffer.from(checksummed);
  badBlock[15 + 4 + content.length] ^= 0xff;
  assert.throws(() => decodeLz4Frame(badBlock, content.length), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badContent = Buffer.from(checksummed);
  badContent[badContent.length - 1] ^= 0xff;
  assert.throws(() => decodeLz4Frame(badContent, content.length), {
    icebergCode: 'CORRUPT_DATA',
  });

  const linkedContent = Buffer.from('AAAAA');
  const linked = frameBytes({
    content: linkedContent,
    flags: 0x48,
    blocks: [
      { raw: true, data: Buffer.of(0x41) },
      { raw: false, data: Buffer.of(0, 1, 0) },
    ],
  });
  assert.deepEqual(decodeLz4Frame(linked, linkedContent.length), linkedContent);

  const badSize = frameBytes({
    content: Buffer.alloc(0),
    blocks: [],
    descriptor: 0x30,
  });
  assert.throws(() => decodeLz4Frame(badSize, 0), {
    icebergCode: 'CORRUPT_DATA',
  });
});

test('round trips Hadoop blocks and rejects malformed chunk framing', () => {
  for (const input of [
    Buffer.alloc(0),
    Buffer.from('hadoop block'),
    Buffer.from('repeated hadoop content '.repeat(500)),
    Buffer.alloc(70_000, 0x62),
  ]) {
    const encoded = encodeHadoopLz4(input);
    assert.deepEqual(decodeHadoopLz4(encoded, input.length), input);
  }

  assert.deepEqual(decodeHadoopLz4(Buffer.alloc(0), 0), Buffer.alloc(0));
  assert.throws(() => decodeHadoopLz4(Buffer.from([0, 0, 0]), 0), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => decodeHadoopLz4(u32be(2), 1), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => decodeHadoopLz4(Buffer.alloc(8), 0), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => decodeHadoopLz4(Buffer.concat([u32be(1), u32be(0)]), 1), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => decodeHadoopLz4(u32be(1), 1), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => decodeHadoopLz4(Buffer.concat([
    u32be(1), u32be(2), Buffer.of(0x10),
  ]), 1), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => decodeHadoopLz4(Buffer.concat([
    u32be(1), u32be(1), Buffer.of(0),
  ]), 1), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => decodeHadoopLz4(Buffer.concat([
    u32be(1), u32be(2), Buffer.of(0x10, 0x41),
  ]), 2), /decoded 1 bytes; expected 2/);

  const incomplete = Buffer.concat([
    u32be(5), u32be(2), Buffer.of(0x10, 0x41),
    u32be(2), Buffer.of(0x10, 0x42),
  ]);
  assert.throws(() => decodeHadoopLz4(incomplete, 5), {
    icebergCode: 'CORRUPT_DATA',
  });
});
