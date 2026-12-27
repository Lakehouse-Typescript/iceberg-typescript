import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  IcebergError, isIcebergError,
} from 'iceberg-typescript/errors';
import { isIcebergError as fromRoot } from 'iceberg-typescript';

test('isIcebergError matches the public class and icebergCode', () => {
  assert.equal(fromRoot, isIcebergError);
  const error = new IcebergError('COMMIT_CONFLICT', 'Version changed');
  assert.ok(isIcebergError(error));
  assert.ok(isIcebergError(error, 'COMMIT_CONFLICT'));
  assert.ok(isIcebergError(error, 'different', 'COMMIT_CONFLICT'));
  assert.equal(isIcebergError(error, 'different'), false);
  assert.equal(isIcebergError({ icebergCode: 'COMMIT_CONFLICT' }), false);
  assert.equal(isIcebergError(null), false);
});
