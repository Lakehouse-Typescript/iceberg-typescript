import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  brotliCompressSync,
  brotliDecompressSync,
  constants,
} from 'node:zlib';
import { parquetWriteCompression } from '../../../dist/parquet/compression.js';

const input = Buffer.from('Parquet Brotli compression '.repeat(200));

function checkQuality(properties, quality, column) {
  const compression = parquetWriteCompression({
    'write.parquet.compression-codec': 'brotli',
    ...properties,
  }, false);
  const file = column ? compression.forColumn(column) : compression.file;
  const bytes = file.compressors.BROTLI(input);
  const expected = brotliCompressSync(input, {
    params: { [constants.BROTLI_PARAM_QUALITY]: quality },
  });
  assert.deepEqual(bytes, expected);
  assert.deepEqual(brotliDecompressSync(bytes), input);
}

test('Parquet Brotli favors fast writes by default', () => {
  checkQuality({}, 4);
});

test('Parquet Brotli respects file and column quality settings', () => {
  checkQuality({ 'write.parquet.compression-level': '11' }, 11);
  checkQuality({
    'write.parquet.compression-level': '6',
    'write.parquet.compression-level.column.message': '1',
  }, 1, 'message');
});
