import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  compressBlock,
  decompress,
} from '../../dist/avro/container/block-codecs.js';
import { orcDecompress } from '../../dist/orc/wire.js';
import { decodeUtf8 } from '../../dist/values/index.js';

test('classifies corrupt native compression blocks', () => {
  const invalid = Buffer.from([255, 255, 255]);
  for (const codec of ['deflate', 'zstandard']) {
    assert.throws(() => decompress(codec, invalid, 1024), {
      icebergCode: 'CORRUPT_DATA',
    });
    const raw = Buffer.from('valid block');
    assert.deepEqual(decompress(codec, compressBlock(codec, raw), 1024), raw);
  }
  for (const codec of [1, 5, 6]) {
    const block = Buffer.concat([
      Buffer.from([invalid.length << 1, 0, 0]),
      invalid,
    ]);
    assert.throws(() => orcDecompress(block, codec, 1024), {
      icebergCode: 'CORRUPT_DATA',
    });
  }
  assert.throws(() => decompress('unknown', invalid, 1024), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.throws(
    () =>
      decompress('deflate', compressBlock('deflate', Buffer.alloc(2048)), 8),
    {
      icebergCode: 'DATA_SIZE_LIMIT',
    },
  );
});

test('classifies invalid UTF-8 while retaining the decoder error type', () => {
  assert.throws(
    () => decodeUtf8(Buffer.from([255])),
    (error) =>
      error instanceof TypeError && error.icebergCode === 'CORRUPT_DATA',
  );
});
