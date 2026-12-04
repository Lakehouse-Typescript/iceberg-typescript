import assert from 'node:assert/strict';
import { test } from 'node:test';
import { toPlannedFile } from
  '../../dist/scan/planning/planned-file.js';

test('rejects a manifest entry without a data sequence number', () => {
  assert.throws(() => toPlannedFile({
    file: { path: 'file:///warehouse/data.parquet' },
    snapshotId: 1n,
    dataSequenceNumber: null,
    fileSequenceNumber: 1n,
  }, 0), { icebergCode: 'INVALID_METADATA' });
});
