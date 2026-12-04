import assert from 'node:assert/strict';
import test from 'node:test';
import {
  isDataFormat,
  isFileFormat,
  isWriteFormat,
  manifestFileFormat,
} from '../../dist/io/files/formats.js';

test('recognizes write formats and normalizes manifest formats', () => {
  assert.equal(isWriteFormat('avro'), true);
  assert.equal(isWriteFormat('puffin'), false);
  assert.equal(isDataFormat('PARQUET'), true);
  assert.equal(isDataFormat('PUFFIN'), false);
  assert.equal(isFileFormat('PUFFIN'), true);
  assert.equal(isFileFormat('UNKNOWN'), false);
  assert.equal(manifestFileFormat('avro'), 'AVRO');
  assert.equal(manifestFileFormat('puffin'), 'PUFFIN');
  assert.throws(
    () => manifestFileFormat('unknown'),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
});
