import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeParquetLzo, lzoBlock } from '../../../dist/compression/lzo.js';
import { decodeParquet } from '../../../dist/entrypoints/parquet.js';
import {
  parquetFixture,
  parquetV1Page,
} from '../parquet-fixtures.mjs';

const shape = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'value', type: 'int', required: true }],
};
const physicalSchema = [
  { field_1: 1, field_3: 0, field_4: 'value', field_9: 1 },
];

function word(value) {
  const bytes = Buffer.alloc(4);
  bytes.writeUInt32BE(value);
  return bytes;
}

function framedBlock(chunks, blockLength = 4) {
  return Buffer.concat([
    word(blockLength),
    ...chunks.flatMap((chunk) => [word(chunk.length), chunk]),
  ]);
}

const corruptionCode = (error) =>
  ['CORRUPT_DATA', 'DATA_SIZE_LIMIT'].includes(error.icebergCode);

test('reads Parquet LZO pages with raw LZO1X data', async () => {
  const plain = Buffer.from([42, 0, 0, 0]);
  const compressed = Buffer.from([17 + plain.length, ...plain, 17, 0, 0]);
  const file = parquetFixture(
    physicalSchema,
    [{
      path: ['value'],
      type: 1,
      codec: 3,
      pages: [parquetV1Page(compressed, 1, 0, plain.length)],
    }],
    1,
  );

  assert.deepEqual(await decodeParquet(file, shape), [{ value: 42 }]);
});

test('reports malformed Parquet LZO pages as corrupt data', async () => {
  const file = parquetFixture(
    physicalSchema,
    [{
      path: ['value'],
      type: 1,
      codec: 3,
      pages: [parquetV1Page(Buffer.from([18, 42]), 1, 0, 1)],
    }],
    1,
  );

  await assert.rejects(decodeParquet(file, shape), /Truncated LZO block/);
});

test('decodes empty, raw, and Hadoop framed Parquet LZO blocks', () => {
  const raw = Buffer.from([21, 42, 0, 0, 0, 17, 0, 0]);
  const expected = Buffer.from([42, 0, 0, 0]);
  assert.deepEqual(decodeParquetLzo(Buffer.alloc(0), 0), Buffer.alloc(0));
  assert.deepEqual(decodeParquetLzo(word(0), 0), Buffer.alloc(0));
  assert.deepEqual(decodeParquetLzo(raw, expected.length), expected);

  const split = framedBlock([raw.subarray(0, 2), raw.subarray(2)]);
  const framed = Buffer.concat([split, word(0)]);
  assert.deepEqual(decodeParquetLzo(framed, expected.length), expected);

  const multiple = Buffer.concat([
    framedBlock([raw]),
    framedBlock([raw]),
    word(0),
  ]);
  assert.deepEqual(
    decodeParquetLzo(multiple, expected.length * 2),
    Buffer.concat([expected, expected]),
  );
});

test('rejects incomplete LZO markers and Hadoop frame headers', () => {
  assert.throws(
    () => lzoBlock(Buffer.alloc(0), 4),
    /Truncated LZO block/,
  );
  assert.throws(
    () => lzoBlock(Buffer.from([16, 1, 0, 0]), 4),
    /Invalid LZO end marker/,
  );
  assert.throws(
    () => decodeParquetLzo(Buffer.from([1, 0, 0, 0]), 4),
    corruptionCode,
  );
  assert.throws(
    () => decodeParquetLzo(framedBlock([Buffer.from([21, 42])]), 4),
    corruptionCode,
  );
  assert.throws(
    () => lzoBlock(Buffer.from([20, 97, 98, 99]), 2),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
});

test('covers LZO match states and Hadoop frame boundaries', () => {
  assert.deepEqual(
    lzoBlock(Buffer.from([18, 97, 0, 0, 17, 0, 0]), 3),
    Buffer.from('aaa'),
  );

  const literalHeader = Buffer.from([0, ...Array(8).fill(0), 1]);
  const literals = Buffer.alloc(2059, 97);
  const match = Buffer.from([0, 0, 17, 0, 0]);
  const longMatch = lzoBlock(
    Buffer.concat([literalHeader, literals, match]),
    2062,
  );
  assert.equal(longMatch.length, 2062);

  const raw = Buffer.from([21, 42, 0, 0, 0, 17, 0, 0]);
  const truncatedHeader = Buffer.concat([
    word(4), word(2), Buffer.from([21, 42, 0, 1]),
  ]);
  const emptyChunk = framedBlock([Buffer.alloc(0)]);
  const oversizedChunk = Buffer.concat([
    word(4), word(3), Buffer.from([21, 42]),
  ]);
  const oversizedBlock = framedBlock([raw], 8);
  const wrongDecodedLength = framedBlock([raw]);
  for (const [frame, length] of [
    [truncatedHeader, 4],
    [emptyChunk, 4],
    [oversizedChunk, 4],
    [oversizedBlock, 4],
    [wrongDecodedLength, 5],
  ]) {
    assert.throws(() => decodeParquetLzo(frame, length), corruptionCode);
  }
  assert.throws(
    () => decodeParquetLzo(Buffer.from([17, 0, 0]), 1),
    /decoded fewer than 1 bytes/,
  );
});
