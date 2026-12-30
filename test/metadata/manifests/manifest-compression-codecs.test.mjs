import assert from 'node:assert/strict';
import { test } from 'node:test';
import { crc32 } from 'node:zlib';
import { decompressBzip2 } from '../../../dist/compression/bzip2.js';
import { decompressXz } from '../../../dist/compression/xz.js';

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
const xzChecks = [
  [
    'no check',
    Buffer.from([
      '/Td6WFoAAAD/EtlBBMAaFiEBFgAAAAAAAAAAAByqO3QBABVjaGVja3N1bXMgYW5kIGZp',
      'bHRlcnMKAAAAAAEuFlYJVd8Gcp56AQAAAAAAWVo=',
    ].join(''), 'base64'),
  ],
  [
    'CRC32',
    Buffer.from([
      '/Td6WFoAAAFpIt42BMAaFiEBFgAAAAAAAAAAAByqO3QBABVjaGVja3N1bXMgYW5kIGZp',
      'bHRlcnMKAAAA3rBuZQABMhYLVCI5kEKZDQEAAAAAAVla',
    ].join(''), 'base64'),
  ],
  [
    'CRC64',
    Buffer.from([
      '/Td6WFoAAATm1rRGBMAaFiEBFgAAAAAAAAAAAByqO3QBABVjaGVja3N1bXMgYW5kIGZp',
      'bHRlcnMKAAAAJG7P4gz6ijMAATYWD5FOXR+2830BAAAAAARZWg==',
    ].join(''), 'base64'),
  ],
  [
    'SHA-256',
    Buffer.from([
      '/Td6WFoAAArh+wyhBMAaFiEBFgAAAAAAAAAAAByqO3QBABVjaGVja3N1bXMgYW5kIGZp',
      'bHRlcnMKAAAAetRKHywAiaGRO2U+ha2h8k0eb25nfpFEK3+CYuiPcacAAU4W8WKouhib',
      'S5oBAAAAAApZWg==',
    ].join(''), 'base64'),
  ],
  [
    'Delta',
    Buffer.from([
      '/Td6WFoAAAFpIt42BMEaFgMBASEBEAAAAAAAALKkRsIBABVjaAL7BhAK+v6z7k4DsgJJ',
      'Bgv5/g6YAAAA3rBuZQABMhYLVCI5kEKZDQEAAAAAAVla',
    ].join(''), 'base64'),
  ],
];
const xzFilterPlain = 'checksums and filters\n';
const bzipBlockMagic = 0x314159265359n;
const bzipEndMagic = 0x177245385090n;

class BitWriter {
  bits = [];

  write(value, width) {
    const number = BigInt(value);
    for (let bit = width - 1; bit >= 0; bit--) {
      this.bits.push(Number((number >> BigInt(bit)) & 1n));
    }
  }

  toBuffer() {
    const output = Buffer.alloc(Math.ceil(this.bits.length / 8));
    this.bits.forEach((value, index) => {
      output[index >> 3] |= value << (7 - (index & 7));
    });
    return output;
  }
}

function bzipBlock({
  level = '1',
  marker = bzipBlockMagic,
  expectedCrc = 0,
  randomized = 0,
  original = 0,
  groups = 0x8000,
  usedMasks = [0xc000],
  tableCount = 2,
  selectorCount = 1,
  selectorIndices = Array(selectorCount).fill(0),
  tableLengths,
  dataCodes = [],
  dataRawBits,
}) {
  const writer = new BitWriter();
  writer.write(0x425a68, 24);
  writer.write(level.charCodeAt(0), 8);
  writer.write(marker, 48);
  writer.write(expectedCrc, 32);
  if (marker !== bzipBlockMagic) {
    return writer.toBuffer();
  }
  writer.write(randomized, 1);
  writer.write(original, 24);
  writer.write(groups, 16);
  let alphabetSize = 0;
  for (let group = 0; group < 16; group++) {
    if (groups & (0x8000 >>> group)) {
      const used = usedMasks[group] ?? 0;
      writer.write(used, 16);
      for (let bits = used; bits; bits &= bits - 1) {
        alphabetSize++;
      }
    }
  }
  writer.write(tableCount, 3);
  writer.write(selectorCount, 15);
  for (const index of selectorIndices) {
    for (let i = 0; i < index; i++) {
      writer.write(1, 1);
    }
    writer.write(0, 1);
  }
  const size = alphabetSize + 2;
  const lengths = tableLengths ?? Array.from(
    { length: tableCount },
    () => Array(size).fill(2),
  );
  for (const table of lengths) {
    let length = table[0] ?? 2;
    writer.write(length, 5);
    for (const target of table) {
      while (length !== target) {
        writer.write(1, 1);
        const decrease = target < length;
        writer.write(decrease ? 1 : 0, 1);
        length += decrease ? -1 : 1;
      }
      writer.write(0, 1);
    }
  }
  for (const bit of dataRawBits ?? []) {
    writer.write(bit, 1);
  }
  for (const code of dataCodes) {
    writer.write(code, 2);
  }
  return writer.toBuffer();
}

function bzipEndMarkerPosition(input) {
  for (let start = input.length * 8 - 80; start >= 0; start--) {
    let marker = 0n;
    for (let bit = 0; bit < 48; bit++) {
      marker = (marker << 1n) |
        BigInt((input[(start + bit) >> 3] >>
          (7 - ((start + bit) & 7))) & 1);
    }
    if (marker === bzipEndMagic) {
      return start;
    }
  }
}

function xzBlockLayout(stream, checkSize) {
  const footer = stream.length - 12;
  const indexStart = footer - (stream.readUInt32LE(footer + 4) + 1) * 4;
  const unpadded = stream[indexStart + 2];
  const padded = Math.ceil(unpadded / 4) * 4;
  const blockStart = indexStart - padded;
  const headerSize = (stream[blockStart] + 1) * 4;
  const storedSize = unpadded - headerSize - checkSize;
  return {
    indexStart,
    blockStart,
    padded,
    headerSize,
    dataEnd: headerSize + storedSize,
  };
}

function withXzHeaderByte(stream, block, offset, value) {
  const result = Buffer.from(stream);
  result[block.blockStart + offset] = value;
  const crcOffset = block.blockStart + block.headerSize - 4;
  result.writeUInt32LE(
    crc32(result.subarray(block.blockStart, crcOffset)),
    crcOffset,
  );
  return result;
}

function withXzIndex(stream, index) {
  const footer = stream.length - 12;
  const indexStart = footer - (stream.readUInt32LE(footer + 4) + 1) * 4;
  const indexChecksum = Buffer.alloc(4);
  indexChecksum.writeUInt32LE(crc32(index));
  const footerBytes = Buffer.from(stream.subarray(footer));
  const footerFields = Buffer.alloc(6);
  footerFields.writeUInt32LE(index.length / 4);
  stream.copy(footerFields, 4, footer + 8, footer + 10);
  footerBytes.writeUInt32LE(crc32(footerFields));
  footerFields.copy(footerBytes, 4);
  return Buffer.concat([
    stream.subarray(0, indexStart), index, indexChecksum, footerBytes,
  ]);
}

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

test('Bzip2 decoder rejects every truncated prefix of a valid stream', () => {
  for (let end = 0; end < bzip2.length; end++) {
    assert.throws(
      () => decompressBzip2(bzip2.subarray(0, end), 1024),
      { icebergCode: 'CORRUPT_DATA' },
      `prefix length ${end}`,
    );
  }
});

test('Bzip2 decoder rejects malformed blocks and Huffman tables', () => {
  const cases = [
    ['block size', bzipBlock({ level: '0' }), 'bad block size'],
    ['block signature', bzipBlock({ marker: 0n }), 'bad block signature'],
    ['empty alphabet', bzipBlock({ groups: 0 }), 'empty block alphabet'],
    ['table count', bzipBlock({ tableCount: 1 }), 'bad Huffman table count'],
    [
      'table selector',
      bzipBlock({ selectorIndices: [2] }),
      'bad Huffman table selector',
    ],
    [
      'code length',
      bzipBlock({ tableLengths: [[0, 0, 0, 0], [2, 2, 2, 2]] }),
      'bad Huffman code length',
    ],
    [
      'oversubscribed tree',
      bzipBlock({ tableLengths: [[1, 1, 1, 1], [2, 2, 2, 2]] }),
      'oversubscribed Huffman tree',
    ],
    [
      'unknown code',
      bzipBlock({
        tableLengths: [[20, 20, 20, 20], [20, 20, 20, 20]],
        dataRawBits: Array(20).fill(1),
      }),
      'unknown Huffman code',
    ],
    [
      'selector exhaustion',
      bzipBlock({ dataCodes: Array(50).fill(2) }),
      'too few Huffman table selectors',
    ],
    [
      'block size limit',
      bzipBlock({
        selectorCount: 2001,
        dataCodes: Array(100_001).fill(2),
      }),
      'block exceeds its declared size',
    ],
    [
      'run size limit',
      bzipBlock({ dataCodes: Array(16).fill(1) }),
      'block run exceeds its declared size',
    ],
    [
      'inverse transform position',
      bzipBlock({ original: 0xff_ffff, dataCodes: [2, 3] }),
      'bad inverse transform position',
    ],
    [
      'missing run length',
      bzipBlock({ usedMasks: [0x8000], dataCodes: [1, 0, 2] }),
      'missing run length',
    ],
    [
      'run restoration',
      bzipBlock({ usedMasks: [0x8000], dataCodes: [1, 1, 0, 2] }),
      'bad block checksum',
    ],
    [
      'nonzero run restoration',
      bzipBlock({ original: 4, dataCodes: [1, 0, 2, 3] }),
      'bad block checksum',
    ],
    [
      'block checksum',
      bzipBlock({ dataCodes: [2, 2, 2, 2, 2, 3] }),
      'bad block checksum',
    ],
    [
      'stream checksum',
      bzipBlock({ marker: bzipEndMagic, expectedCrc: 1 }),
      'bad stream checksum',
    ],
  ];
  for (const [name, input, message] of cases) {
    assert.throws(() => decompressBzip2(input, 1024), {
      icebergCode: 'CORRUPT_DATA',
      message: new RegExp(message),
    }, name);
  }
});

test('Bzip2 decoder rejects nonzero stream padding', () => {
  const padding = Buffer.from(bzip2);
  const endMarker = bzipEndMarkerPosition(padding);
  assert.notEqual(endMarker, undefined);
  const firstPaddingBit = endMarker + 80;
  assert.notEqual(firstPaddingBit & 7, 0);
  padding[firstPaddingBit >> 3] |= 1 << (7 - (firstPaddingBit & 7));
  assert.throws(() => decompressBzip2(padding, 1024), {
    icebergCode: 'CORRUPT_DATA',
    message: /nonzero stream padding/,
  });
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

test('XZ decoder supports checksum variants and Delta filters', () => {
  for (const [name, stream] of xzChecks) {
    assert.equal(decompressXz(stream, 1024).toString(), xzFilterPlain, name);
  }
  assert.equal(
    decompressXz(Buffer.concat([xzChecks[0][1], Buffer.alloc(4)]), 1024)
      .toString(),
    xzFilterPlain,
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
  const base = xzChecks[1][1];
  const block = xzBlockLayout(base, 4);
  const badBlockCheck = Buffer.from(base);
  badBlockCheck[block.indexStart - 4] ^= 0xff;
  assert.throws(
    () => decompressXz(badBlockCheck, 1024),
    { icebergCode: 'CORRUPT_DATA' },
  );
});

test('XZ rejects invalid block fields, filters, and padding', () => {
  const base = xzChecks[1][1];
  const block = xzBlockLayout(base, 4);
  const headerCrc = block.blockStart + block.headerSize - 4;
  const badHeaderCheck = Buffer.from(base);
  badHeaderCheck[headerCrc] ^= 0xff;
  const badPadding = Buffer.from(base);
  badPadding[block.blockStart + block.dataEnd] = 1;
  const badSignature = withXzHeaderByte(base, block, 0, 0);
  const oversizedHeader = withXzHeaderByte(base, block, 0, 255);
  const badCompressedSize = withXzHeaderByte(base, block, 2, 27);
  const badUncompressedSize = withXzHeaderByte(base, block, 3, 23);
  const badFilter = withXzHeaderByte(base, block, 6, 41);
  const truncatedFilterProperties = withXzHeaderByte(base, block, 5, 255);
  const badHeaderPadding = withXzHeaderByte(base, block, 7, 1);

  for (const stream of [
    badHeaderCheck,
    badPadding,
    badSignature,
    oversizedHeader,
    badCompressedSize,
    badUncompressedSize,
    badFilter,
    truncatedFilterProperties,
    badHeaderPadding,
  ]) {
    assert.throws(
      () => decompressXz(stream, 1024),
      { icebergCode: 'CORRUPT_DATA' },
    );
  }
});

test('XZ rejects malformed indexes, stream flags, and unsupported checks', () => {
  const base = xzChecks[1][1];
  const footer = base.length - 12;
  const badIndexChecksum = Buffer.from(base);
  badIndexChecksum[footer - 4] ^= 0xff;
  const badIndexPosition = Buffer.from(base);
  badIndexPosition.writeUInt32LE(100, footer + 4);
  badIndexPosition.writeUInt32LE(
    crc32(badIndexPosition.subarray(footer + 4, footer + 10)), footer,
  );
  const badMagic = Buffer.from(base);
  badMagic[0] ^= 0xff;
  const badHeaderChecksum = Buffer.from(base);
  badHeaderChecksum[8] ^= 0xff;
  const unsupportedCheck = Buffer.from(base);
  unsupportedCheck[7] = 2;
  unsupportedCheck.writeUInt32LE(crc32(unsupportedCheck.subarray(6, 8)), 8);
  const unsupportedFooter = unsupportedCheck.length - 12;
  unsupportedCheck[unsupportedFooter + 9] = 2;
  unsupportedCheck.writeUInt32LE(
    crc32(unsupportedCheck.subarray(
      unsupportedFooter + 4, unsupportedFooter + 10,
    )),
    unsupportedFooter,
  );

  for (const stream of [
    badIndexChecksum,
    badIndexPosition,
    badMagic,
    badHeaderChecksum,
    withXzIndex(base, Buffer.from([0, 3, 50, 22])),
    withXzIndex(base, Buffer.from([0, 1, 127, 22])),
    withXzIndex(base, Buffer.from([0, 1, 0x80, 0, 22, 0, 0, 0])),
    withXzIndex(base, Buffer.from([0, 2, 50, 22])),
    withXzIndex(base, Buffer.from([
      0, 1, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0,
    ])),
  ]) {
    assert.throws(
      () => decompressXz(stream, 1024),
      { icebergCode: 'CORRUPT_DATA' },
    );
  }
  assert.throws(
    () => decompressXz(unsupportedCheck, 1024),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );

  const delta = xzChecks[4][1];
  assert.throws(
    () => decompressXz(
      withXzHeaderByte(delta, xzBlockLayout(delta, 4), 4, 4), 1024,
    ),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );

  const crc64 = xzChecks[2][1];
  const badCrc64 = Buffer.from(crc64);
  const crc64Footer = badCrc64.length - 12;
  const crc64Index =
    crc64Footer - (badCrc64.readUInt32LE(crc64Footer + 4) + 1) * 4;
  badCrc64[crc64Index - 8] ^= 0xff;
  assert.throws(
    () => decompressXz(badCrc64, 1024),
    { icebergCode: 'CORRUPT_DATA' },
  );

  assert.equal(
    decompressXz(
      withXzHeaderByte(base, xzBlockLayout(base, 4), 6, 40), 1024,
    ).toString(),
    xzFilterPlain,
  );
});
