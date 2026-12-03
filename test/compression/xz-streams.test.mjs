import assert from 'node:assert/strict';
import { crc32 } from 'node:zlib';
import { test } from 'node:test';
import { decompressXz } from '../../dist/compression/xz.js';

const checkPlain = Buffer.from('Iceberg XZ check fixture\n'.repeat(5));
const checkStreams = {
  none: Buffer.from(
    [
      '/Td6WFoAAAD/EtlBBMAofSEBFgAAAAAAAAAAAPhPudfgAHwAIF0AJJjIpjZywPLl9bd+',
      '2wA3Ic09amCaqjT8r+Ljdgb6gAAAAAE8fVXBwX0Gcp56AQAAAAAAWVo=',
    ].join(''),
    'base64',
  ),
  crc32: Buffer.from(
    [
      '/Td6WFoAAAFpIt42BMAofSEBFgAAAAAAAAAAAPhPudfgAHwAIF0AJJjIpjZywPLl9bd+',
      '2wA3Ic09amCaqjT8r+Ljdgb6gAAAo1YabgABQH2v90v+kEKZDQEAAAAAAVla',
    ].join(''),
    'base64',
  ),
  sha256: Buffer.from(
    [
      '/Td6WFoAAArh+wyhBMAofSEBFgAAAAAAAAAAAPhPudfgAHwAIF0AJJjIpjZywPLl9bd+',
      '2wA3Ic09amCaqjT8r+Ljdgb6gAAAtbPnXWwrtBLiFxRBYm2Y04lTkscCsMj6jDxTSzXI',
      'hQ8AAVx98qo8GBibS5oBAAAAAApZWg==',
    ].join(''),
    'base64',
  ),
  crc64: Buffer.from(
    [
      '/Td6WFoAAATm1rRGBMAofSEBFgAAAAAAAAAAAPhPudfgAHwAIF0AJJjIpjZywPLl9bd+',
      '2wA3Ic09amCaqjT8r+Ljdgb6gAAAt1MG6wkV1mkAAUR9qzInmh+2830BAAAAAARZWg==',
    ].join(''),
    'base64',
  ),
};

const multiPlain = Buffer.from('0123456789abcdef'.repeat(256));
const multiBlockXz = Buffer.from(
  [
    '/Td6WFoAAATm1rRGA8AkgAghARYAAAAAEAPSE+AD/wAcXQAYDEKSame8DtEzLOTMQinA',
    'nEqPfv+2/sxhxRAAABg1oZOZzh96A8AkgAghARYAAAAAEAPSE+AD/wAcXQAYDEKSame8',
    'DtEzLOTMQinAnEqPfv+2/sxhxRAAABg1oZOZzh96A8AkgAghARYAAAAAEAPSE+AD/wAc',
    'XQAYDEKSame8DtEzLOTMQinAnEqPfv+2/sxhxRAAABg1oZOZzh96A8AkgAghARYAAAAA',
    'EAPSE+AD/wAcXQAYDEKSame8DtEzLOTMQinAnEqPfv+2/sxhxRAAABg1oZOZzh96AAQ8',
    'gAg8gAg8gAg8gAgAAC1Gkw+sJz4tBAAAAAAEWVo=',
  ].join(''),
  'base64',
);
const paddedXz = Buffer.from(
  [
    '/Td6WFoAAAD/EtlBBMAFASEBFgAAAAAAAAAAAASCaY0BAABhAAAAAAABGQGlLIHMBnKe',
    'egEAAAAAAFla',
  ].join(''),
  'base64',
);
const matchRunsPlain = Buffer.from(
  'A'.repeat(2) + 'B'.repeat(3) + 'C'.repeat(8) + 'D'.repeat(12) +
    'E'.repeat(18) + 'F'.repeat(26) + 'G'.repeat(40) + 'H'.repeat(60) +
    'I'.repeat(90) + 'J'.repeat(120),
);
const matchRunsXz = Buffer.from(
  [
    '/Td6WFoAAAD/EtlBBMAj+wIhARgAAAAAAAAAAPhyV6PgAXoAG10AIOEHQIkYjCjyN9a/',
    'kqwtVHmStUBhml8DAIIAAAAAATf7AgAAAA9Kx0+oAAr8AgAAAAAAWVo=',
  ].join(''),
  'base64',
);
const repeatedDistancePattern = Buffer.alloc(4096);
for (let i = 0; i < repeatedDistancePattern.length; i++) {
  repeatedDistancePattern[i] =
    (i * 73 + (i >> 2) * 19 + Math.floor(i / 17) * 7) & 255;
}
const repeatedDistancePlain = Buffer.concat([
  repeatedDistancePattern,
  repeatedDistancePattern.subarray(0, 1700),
  repeatedDistancePattern.subarray(0, 900),
  repeatedDistancePattern,
]);
const repeatedDistanceXz = Buffer.from(
  [
    '/Td6WFoAAAD/EtlBBMDWBahUIQEYAAAAAAAAAL1qRFPgKicCzl0AABNVabUkpdjGG5ZF',
    'vVVNWXfopAoTQmd8alSKjXlDYO8V0iwn313bAJs+F5OLKqRZPnx16SgK1b+Y+xlgo5NL',
    'khDju5iNsSdFvDnvP1sLFvykZLaQv+S3xyrtktvlZjcbbMUChVlvpjxBGwCe8pNn9fI2',
    'l1D+5xlYpXGzKcZt7bP9C2tI1JG6fMFGEoX75A/y8FUZZmwVe0hnBBh3olAeInwZ4jy3',
    'gWrIrGUcThTzA7rHJq7BgNlanVbWhjeXWU33eILMjOBgAyvOyi1qybSwdKARCcXc/VFL',
    '4irxmDvB8dBV2zHH320Fby1ec2dFrk2VcLfp5ciDwfHoxsX3nSo6M1TMTr9EP8SnK2VQ',
    '/GJUwyi7bJmnwBo/+Twhpj3f8V14AENctCaqUKPN8nlCzuW3jPU4NQ34kc05VwotUQVa',
    '6qwCE1S+HmLcq+GOa3mYAY7p1UAk7SpQ7OmYtmCJjVR3z2a+ct2D14mlwhiQlyWdFzun',
    'T1Z1Ns+ZcUQMvT6Y7uwv7UVUTCh7TMY1m4AhIANkticZNRZIyhEiECCQQCMhMCKRhSer',
    'rFBE8pAlxweKDYqbWzAG32tjiZiMF/2YrrTVIarZa1D8P1YFhbDE9JPtTaGyVVKhq+Fw',
    'yoJ4cCd5S0ehkzH5y4JwJWWGE0A6ePP6FGCFcS/L9k833W5M+rW86F5jj6nSt+ZFvLda',
    '36bSwLBEmmrqkjWpkxODJoX358F559tyA5nM2wQdIUfov2yh5o7gwA6HA9ohiVuPZY68',
    'Hw6VAYeDRVmBMpxaNnxBxc4E0nQvmdXqMle/bhVYBb3LDISpOXfBgkbHag9Mz2mTsrYP',
    '60WXkqbGjPKRYtHkd6yYT0lkp7JLGxsvYLBocszeMAeHYdU7Og3dd2S3Z5YL3dxiMJim',
    '1wgv/4gUy6xgOmEFDsI9rCaSUaq0AD72vBYmeeHaAu92Z3s8+M8V/qFXvQAAAAAB6gWo',
    'VAAAz9QAX6gACvwCAAAAAABZWg==',
  ].join(''),
  'base64',
);

const deltaPlain = Buffer.from(
  'delta filter covers repeated byte patterns: 0123456789abcdef\n'.repeat(20),
);
const deltaXz = Buffer.from(
  [
    '/Td6WFoAAAFpIt42BMFVxAkDAQMhARAAAAAAAKpMgjngBMMATV0AMhlJ3DQrLsOFmHOZ',
    '9FnzjWsFXpqNQ/jbeThX5rVIh+joS1kW2wY+UP0QU6D03xWngaaxgubwnwnQWrDNhSid',
    'xWafOI9Lg9coXtg8nAAAAAAAOwCJbQABbcQJAAAAyMmiFj4wDYsCAAAAAAFZWg==',
  ].join(''),
  'base64',
);

const distancePattern = Buffer.alloc(4096);
for (let i = 0; i < distancePattern.length; i++) {
  distancePattern[i] = (i * 37 + (i >> 3) * 19) & 255;
}
const distancePlain = Buffer.concat([
  distancePattern,
  distancePattern.subarray(0, 1024),
  distancePattern.subarray(2048),
  Buffer.from('A'.repeat(700)),
  distancePattern,
]);
const distanceXz = Buffer.from(
  [
    '/Td6WFoAAAD/EtlBBMCeBLxdIQEYAAAAAAAAAPmyYYjgLrsCFl0AAAoZH3B5d6yETDP0',
    'cWkYhaR5sSLatmcEmhmPDN1KuwM4IQPj9N2w1nackhsn0PzIlQyHUUhGB8bqIAHifbV0',
    'YEzktku4IT2NHiJFA+Cff0+1rhbkbzbt9ngbf3uYRDrbdAplkGzAhdZA1oeDgtwlJj2b',
    'EIUAiwXGViRc/UZhqAxY7SPbS648IeARUJcQXK7iN1DisPv9Wa9/eUfjCLtanA1gdPuq',
    'Io4WFyqU7MBKoV8gSbFN91LS/D8K0Y93fjManbj4G9HSZ/XYzTgtOqUmh+bG0d5bqGRv',
    'DCHQRg62IcJ2qTS0c/QrEqxvzPyZnKhZzjAZVLTHAI0EybOgRg0yR/qTLDs6L67/IPEr',
    'D1O8uGtEbPfjJQ467J4DXeWGDQz1YKvXo5V5gvTee93uryhd+quCf5ATFRpSZdA0DE4h',
    'rf2ERXRDkKjwLZEUGvOQCJt8CcbWwvZ/TgeJ15LOn7QuVu5iQc7tGyzYrtjSdANFOvBZ',
    'yNRcQCFbf8tBB+5oSdwpI1jHyTKJgTrrZxQGFj+Pt3AXcFPgGh8oil9An1x1cN51ZZJv',
    'e8GQFs9XHpT9TZiB1A0Ex4OuAF10YYR01NgcrRpASY98YbNvTawADuSnjprUEjT3W0H+',
    'eNdCre/uZkm6aQ0OFy3Yr53ui1F4b68x/6GTzynczjAUbhHRHRap4rkFjSc6T92V42yN',
    'AifTLqvlJPtHSwjgAAAAAAGyBLxdAACijBdSqAAK/AIAAAAAAFla',
  ].join(''),
  'base64',
);

function readVli(bytes, offset) {
  const start = offset;
  let value = 0;
  let shift = 0;
  while (true) {
    const byte = bytes[offset++];
    assert.notEqual(byte, undefined);
    value += (byte & 0x7f) * 2 ** shift;
    if (byte < 0x80) {
      return { value, start, end: offset };
    }
    shift += 7;
  }
}

function writeVli(bytes, start, end, value) {
  const encoded = [];
  do {
    let byte = value & 0x7f;
    value = Math.floor(value / 128);
    if (value) {
      byte |= 0x80;
    }
    encoded.push(byte);
  } while (value);
  assert.equal(encoded.length, end - start);
  Buffer.from(encoded).copy(bytes, start);
}

function rewriteBlockHeader(source, mutate) {
  const bytes = Buffer.from(source);
  const start = 12;
  const headerSize = (bytes[start] + 1) * 4;
  const header = bytes.subarray(start, start + headerSize - 4);
  mutate(header);
  bytes.writeUInt32LE(crc32(header), start + headerSize - 4);
  return bytes;
}

function blockFields(header) {
  const flags = header[1];
  let offset = 2;
  const sizes = {};
  for (const [mask, name] of [[0x40, 'compressed'], [0x80, 'uncompressed']]) {
    if (flags & mask) {
      const field = readVli(header, offset);
      sizes[name] = field;
      offset = field.end;
    }
  }
  const filter = readVli(header, offset);
  const propertySize = readVli(header, filter.end);
  return {
    flags,
    sizes,
    filter,
    propertySize,
    property: {
      start: propertySize.end,
      end: propertySize.end + propertySize.value,
    },
  };
}

function setStreamCheck(source, check) {
  const bytes = Buffer.from(source);
  bytes[7] = check;
  bytes[bytes.length - 3] = check;
  bytes.writeUInt32LE(crc32(bytes.subarray(6, 8)), 8);
  const footer = bytes.length - 12;
  bytes.writeUInt32LE(
    crc32(bytes.subarray(footer + 4, bytes.length - 2)), footer,
  );
  return bytes;
}

function indexFields(bytes) {
  const footer = bytes.length - 12;
  const backward = (bytes.readUInt32LE(footer + 4) + 1) * 4;
  const indexStart = footer - backward;
  const count = readVli(bytes, indexStart + 1);
  const unpadded = readVli(bytes, count.end);
  const size = readVli(bytes, unpadded.end);
  return {
    footer,
    indexStart,
    count,
    unpadded,
    size,
    indexLength: footer - 4 - indexStart,
  };
}

function rewriteIndex(source, mutate) {
  const bytes = Buffer.from(source);
  const fields = indexFields(bytes);
  const index = bytes.subarray(fields.indexStart, fields.footer - 4);
  mutate(index);
  bytes.writeUInt32LE(crc32(index), fields.footer - 4);
  return bytes;
}

function rewriteFooterBackwardSize(source, backwardSize) {
  const bytes = Buffer.from(source);
  const footer = bytes.length - 12;
  bytes.writeUInt32LE(backwardSize, footer + 4);
  bytes.writeUInt32LE(
    crc32(bytes.subarray(footer + 4, bytes.length - 2)), footer,
  );
  return bytes;
}

test('XZ accepts each supported check and stream padding', () => {
  for (const stream of Object.values(checkStreams)) {
    assert.deepEqual(decompressXz(stream, 1024), checkPlain);
  }
  assert.deepEqual(
    decompressXz(Buffer.concat([checkStreams.none, Buffer.alloc(4)]), 1024),
    checkPlain,
  );
  assert.deepEqual(decompressXz(paddedXz, 8), Buffer.from('a'));
});

test('XZ decodes multiple blocks and delta filters', () => {
  assert.deepEqual(decompressXz(multiBlockXz, 5000), multiPlain);
  assert.deepEqual(decompressXz(deltaXz, 2048), deltaPlain);
  assert.deepEqual(decompressXz(distanceXz, 16384), distancePlain);
  assert.deepEqual(decompressXz(matchRunsXz, 512), matchRunsPlain);
  assert.deepEqual(
    decompressXz(repeatedDistanceXz, 12000), repeatedDistancePlain,
  );
});

test('XZ rejects unsupported checks and malformed block checksums', () => {
  assert.throws(
    () => decompressXz(setStreamCheck(checkStreams.none, 2), 1024),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );

  const corrupted = Buffer.from(checkStreams.crc32);
  const block = indexFields(corrupted);
  const checkOffset = 12 + block.unpadded.value - 4;
  corrupted[checkOffset] ^= 0xff;
  assert.throws(() => decompressXz(corrupted, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badCrc64 = Buffer.from(checkStreams.crc64);
  badCrc64[12 + indexFields(badCrc64).unpadded.value - 8] ^= 0xff;
  assert.throws(() => decompressXz(badCrc64, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const blockHeaderSize = (repeatedDistanceXz[12] + 1) * 4;
  const badDistance = Buffer.from(repeatedDistanceXz);
  badDistance[12 + blockHeaderSize + 7] ^= 1;
  assert.throws(() => decompressXz(badDistance, 12000), {
    icebergCode: 'CORRUPT_DATA',
  });

  const oversizedMatch = Buffer.from(repeatedDistanceXz);
  oversizedMatch[12 + blockHeaderSize + 720] ^= 0x10;
  assert.throws(() => decompressXz(oversizedMatch, 12000), {
    icebergCode: 'CORRUPT_DATA',
  });
});

test('XZ validates optional block sizes, properties, and header checksums', () => {
  for (const name of ['compressed', 'uncompressed']) {
    const mismatch = rewriteBlockHeader(checkStreams.none, (header) => {
      const field = blockFields(header).sizes[name];
      writeVli(header, field.start, field.end, field.value + 1);
    });
    assert.throws(() => decompressXz(mismatch, 1024), {
      icebergCode: 'CORRUPT_DATA',
    });
  }

  const largeDictionary = rewriteBlockHeader(checkStreams.none, (header) => {
    const property = blockFields(header).property;
    header[property.start] = 40;
  });
  assert.deepEqual(decompressXz(largeDictionary, 1024), checkPlain);

  const invalidDictionary = rewriteBlockHeader(checkStreams.none, (header) => {
    const property = blockFields(header).property;
    header[property.start] = 41;
  });
  assert.throws(() => decompressXz(invalidDictionary, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badHeader = Buffer.from(checkStreams.none);
  badHeader[12 + (badHeader[12] + 1) * 4 - 1] ^= 1;
  assert.throws(() => decompressXz(badHeader, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badReservedFlags = rewriteBlockHeader(checkStreams.none, (header) => {
    header[1] |= 4;
  });
  assert.throws(() => decompressXz(badReservedFlags, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badPadding = rewriteBlockHeader(checkStreams.none, (header) => {
    const { property } = blockFields(header);
    assert.ok(property.end < header.length);
    header[property.end] = 1;
  });
  assert.throws(() => decompressXz(badPadding, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badBlockPadding = Buffer.from(paddedXz);
  badBlockPadding[12 + indexFields(badBlockPadding).unpadded.value] = 1;
  assert.throws(() => decompressXz(badBlockPadding, 8), {
    icebergCode: 'CORRUPT_DATA',
  });

  const truncatedProperties = rewriteBlockHeader(
    checkStreams.none,
    (header) => {
      const { propertySize } = blockFields(header);
      header[propertySize.start] = 127;
    },
  );
  assert.throws(() => decompressXz(truncatedProperties, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badFilter = rewriteBlockHeader(deltaXz, (header) => {
    const filter = blockFields(header).filter;
    header[filter.start] = 4;
  });
  assert.throws(() => decompressXz(badFilter, 2048), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
});

test('XZ validates stream, index, and block framing', () => {
  const badMagic = Buffer.from(checkStreams.none);
  badMagic[0] ^= 1;
  assert.throws(() => decompressXz(badMagic, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badStreamCrc = Buffer.from(checkStreams.none);
  badStreamCrc[8] ^= 1;
  assert.throws(() => decompressXz(badStreamCrc, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badFooterCrc = Buffer.from(checkStreams.none);
  badFooterCrc[badFooterCrc.length - 12] ^= 1;
  assert.throws(() => decompressXz(badFooterCrc, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badIndexCrc = Buffer.from(checkStreams.none);
  badIndexCrc[indexFields(badIndexCrc).footer - 4] ^= 1;
  assert.throws(() => decompressXz(badIndexCrc, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const badBackwardSize = rewriteFooterBackwardSize(checkStreams.none, 0);
  assert.throws(() => decompressXz(badBackwardSize, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const truncatedVli = rewriteIndex(checkStreams.none, (index) => {
    index.fill(0x80, 1);
  });
  assert.throws(() => decompressXz(truncatedVli, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const nonCanonicalVli = rewriteIndex(checkStreams.none, (index) => {
    index[1] = 0x80;
    index[2] = 0;
  });
  assert.throws(() => decompressXz(nonCanonicalVli, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const tooLongVli = rewriteIndex(multiBlockXz, (index) => {
    index.fill(0x80, 1, 10);
  });
  assert.throws(() => decompressXz(tooLongVli, 5000), {
    icebergCode: 'CORRUPT_DATA',
  });

  const unsafeVli = rewriteIndex(multiBlockXz, (index) => {
    index.fill(0x80, 1, 9);
    index[9] = 2;
  });
  assert.throws(() => decompressXz(unsafeVli, 5000), {
    icebergCode: 'CORRUPT_DATA',
  });

  const tooManyBlocks = rewriteIndex(multiBlockXz, (index) => {
    index[1] = 9;
  });
  assert.throws(() => decompressXz(tooManyBlocks, 5000), {
    icebergCode: 'CORRUPT_DATA',
  });

  const tinyBlock = rewriteIndex(checkStreams.none, (index) => {
    const unpadded = readVli(index, 2);
    writeVli(index, unpadded.start, unpadded.end, 4);
  });
  assert.throws(() => decompressXz(tinyBlock, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });

  const largeHeader = rewriteBlockHeader(checkStreams.none, (header) => {
    header[0] = 15;
  });
  assert.throws(() => decompressXz(largeHeader, 1024), {
    icebergCode: 'CORRUPT_DATA',
  });
});
