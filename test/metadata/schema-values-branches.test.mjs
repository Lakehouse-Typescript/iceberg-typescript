import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  LONG_MAX,
  nextMetadataTimestamp,
  propertyInt,
  tableCreationVersion,
} from '../../dist/metadata/schema/values.js';

test('rejects metadata limits and format versions outside their range', () => {
  assert.throws(() => nextMetadataTimestamp(LONG_MAX), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  assert.throws(
    () => propertyInt({ properties: { 'max-items': 'bad' } }, 'max-items', 5),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(() => tableCreationVersion(99, undefined), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => tableCreationVersion(undefined, 'bad'), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});
