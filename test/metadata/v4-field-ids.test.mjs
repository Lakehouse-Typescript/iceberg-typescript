import assert from 'node:assert/strict';
import test from 'node:test';
import { nextV4PartitionFieldId } from
  '../../dist/metadata/schema/v4-field-ids.js';

test('advances V4 partition field IDs across reserved ranges', () => {
  assert.equal(nextV4PartitionFieldId(8_999), 8_999);
  assert.equal(nextV4PartitionFieldId(9_000), 9_600);
  assert.equal(nextV4PartitionFieldId(9_399), 9_600);
  assert.equal(nextV4PartitionFieldId(9_400), 9_600);
  assert.equal(nextV4PartitionFieldId(9_599), 9_600);
  assert.equal(nextV4PartitionFieldId(9_600), 9_600);
  assert.equal(nextV4PartitionFieldId(10_000), 200_000_000);
  assert.equal(nextV4PartitionFieldId(199_999_999), 200_000_000);
  assert.equal(nextV4PartitionFieldId(200_000_000), 200_000_000);
});
