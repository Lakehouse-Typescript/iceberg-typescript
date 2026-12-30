import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  parquetEncodingId as encodings,
} from '../../../dist/parquet/format.js';
import { ByteWriter } from '../../../dist/parquet/write/pages/byte-writer.js';
import { writeDeltaInt32 } from '../../../dist/parquet/delta.js';
import {
  decodeFlatPagePrefix,
} from '../../../dist/parquet/read/pages/prefix.js';

function decoder(type, convert, definition = 0) {
  return {
    column: { type },
    convert,
    levels: { definition, repetition: 0 },
  };
}

function decodePlain(payload, present, count, definitions, levels = 0) {
  return decodeFlatPagePrefix(
    payload,
    present,
    encodings.PLAIN,
    undefined,
    decoder('BYTE_ARRAY', undefined, levels),
    definitions,
    count,
    present,
  );
}

function dictionaryPayload(width, value, count) {
  return Uint8Array.of(width, count * 2, value);
}

function decodeDictionary(payload, present, count, values) {
  return decodeFlatPagePrefix(
    payload,
    present,
    encodings.RLE_DICTIONARY,
    { values },
    decoder('INT32'),
    undefined,
    count,
    present,
  );
}

function threeBitPayload(present) {
  const groups = Math.ceil(present / 8);
  const payload = new Uint8Array(2 + groups * 3);
  payload[0] = 3;
  payload[1] = (groups << 1) | 1;
  return payload;
}

test('Parquet PLAIN prefixes retain bytes and validate every page length', () => {
  const page = Buffer.alloc(9);
  page.writeUInt32LE(1, 0);
  page[4] = 0xa5;
  page.writeUInt32LE(0, 5);
  const prefix = decodePlain(page, 2, 1);
  assert.equal(prefix.sourceCount, 2);
  assert.deepEqual(prefix.values, [Uint8Array.of(0xa5)]);

  const noValues = decodePlain(Buffer.alloc(4), 1, 1, Uint8Array.of(0), 1);
  assert.deepEqual(noValues.values, []);

  for (const [payload, present, count] of [
    [Buffer.alloc(3), 1, 1],
    [Buffer.from([1, 0, 0, 0, 1, 0, 0, 0]), 2, 2],
    [Buffer.from([2, 0, 0, 0, 0]), 1, 1],
    [Buffer.from([0, 0, 0, 0, 0]), 1, 1],
  ]) {
    assert.throws(
      () => decodePlain(payload, present, count),
      { icebergCode: 'CORRUPT_DATA' },
    );
  }
});

test('Parquet dictionary prefixes validate optimized three-bit indexes', () => {
  const page = threeBitPayload(256);
  const prefix = decodeDictionary(page, 256, 128, ['only']);
  assert.equal(prefix.sourceCount, 256);
  assert.deepEqual(prefix.values, Array(128).fill('only'));

  const invalidFullGroup = threeBitPayload(256);
  invalidFullGroup[2] = 1;
  assert.throws(
    () => decodeDictionary(invalidFullGroup, 256, 128, ['only']),
    { icebergCode: 'CORRUPT_DATA' },
  );

  const invalidPartialGroup = threeBitPayload(257);
  invalidPartialGroup[invalidPartialGroup.length - 3] = 1;
  assert.throws(
    () => decodeDictionary(invalidPartialGroup, 257, 128, ['only']),
    { icebergCode: 'CORRUPT_DATA' },
  );
});

test('Parquet generic dictionary prefixes validate omitted indexes and values', () => {
  const payload = dictionaryPayload(1, 0, 4);
  const prefix = decodeDictionary(payload, 4, 2, ['zero']);
  assert.deepEqual(prefix.values, ['zero', 'zero']);

  assert.throws(
    () => decodeDictionary(dictionaryPayload(2, 2, 4), 4, 2, ['a', 'b']),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.throws(
    () => decodeDictionary(payload, 4, 0, new Array(1)),
    { icebergCode: 'CORRUPT_DATA' },
  );
});

test('Parquet INT32 delta prefixes consume the full page and retain the prefix', () => {
  const input = Int32Array.from([10, 13, 16, 19, 22, 25]);
  const writer = new ByteWriter();
  writeDeltaInt32(writer, input);
  const prefix = decodeFlatPagePrefix(
    writer.getBytes(),
    input.length,
    encodings.DELTA_BINARY_PACKED,
    undefined,
    decoder('INT32'),
    undefined,
    3,
    input.length,
  );
  assert.deepEqual(prefix.values, input.subarray(0, 3));
  assert.equal(prefix.sourceCount, input.length);

  assert.equal(
    decodeFlatPagePrefix(
      Uint8Array.of(), input.length, encodings.DELTA_BINARY_PACKED,
      undefined, decoder('INT64'), undefined, 3, input.length,
    ),
    undefined,
  );
});
