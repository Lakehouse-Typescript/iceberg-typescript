import assert from 'node:assert/strict';
import test from 'node:test';
import { createScanPlanConfig } from
  '../../../dist/catalog/server/rest/scan/config.js';

const startInclusive = 'rest-scan-planning.start-snapshot-inclusive';

test('validates scan plan batch sizes, lifetimes, and start convention', () => {
  assert.deepEqual(createScanPlanConfig({}), {
    batchSize: 100,
    lifetimeMs: 30 * 60 * 1000,
    startSnapshotInclusive: 'false',
  });
  assert.deepEqual(createScanPlanConfig({
    scanPlanBatchSize: 1,
    scanPlanLifetimeMs: 1,
    properties: { [startInclusive]: 'false' },
  }), {
    batchSize: 1,
    lifetimeMs: 1,
    startSnapshotInclusive: 'false',
  });
  assert.deepEqual(createScanPlanConfig({
    scanPlanBatchSize: 10_000,
    properties: { [startInclusive]: 'true' },
    scanPlanLifetimeMs: 0x7fffffff,
  }), {
    batchSize: 10_000,
    lifetimeMs: 0x7fffffff,
    startSnapshotInclusive: 'true',
  });

  for (const scanPlanBatchSize of [0, 1.5, 10_001]) {
    assert.throws(() => createScanPlanConfig({ scanPlanBatchSize }), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  for (const scanPlanLifetimeMs of [0, 1.5, 0x80000000]) {
    assert.throws(() => createScanPlanConfig({ scanPlanLifetimeMs }), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  assert.throws(() => createScanPlanConfig({
    properties: { [startInclusive]: 'TRUE' },
  }), { icebergCode: 'INVALID_ARGUMENT' });
});
