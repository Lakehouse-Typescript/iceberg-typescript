import assert from 'node:assert/strict';
import test from 'node:test';
import { fileRowCountCheck } from '../../dist/io/checks/data-file-count.js';

test('accepts exact row counts and rejects mismatched files', () => {
  const check = fileRowCountCheck({
    path: '/warehouse/events/data/part-1.avro',
    recordCount: 12n,
  });
  assert.equal(check(12n), undefined);
  assert.throws(() => check(11n), {
    icebergCode: 'CORRUPT_DATA',
    message: /Unexpected row count.*expected 12.*found 11/,
  });
});
