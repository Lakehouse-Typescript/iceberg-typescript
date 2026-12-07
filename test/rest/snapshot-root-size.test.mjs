import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from '../../dist/index.js';
import {
  applyTableCommitUpdates,
} from '../../dist/catalog/rest/apply-commit.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function table() {
  return createMetadata(
    'file:///warehouse/table', schema, { formatVersion: 4 },
  );
}

function rootSnapshot(rootSize) {
  return {
    action: 'add-snapshot',
    snapshot: {
      'snapshot-id': 1n,
      'timestamp-ms': 1,
      'sequence-number': 1n,
      'first-row-id': 0n,
      'added-rows': 1n,
      summary: { operation: 'append' },
      'root-manifest': 'file:///warehouse/table/metadata/root.parquet',
      'root-size-in-bytes': rootSize,
    },
  };
}

test('normalizes root manifest size in v4 REST snapshot updates', () => {
  const updated = applyTableCommitUpdates(table(), [rootSnapshot(64)]);
  assert.equal(updated.snapshots[0]['root-size-in-bytes'], 64n);
});

test('rejects a v4 REST snapshot with root size but no root manifest', () => {
  const update = rootSnapshot(64);
  delete update.snapshot['root-manifest'];
  update.snapshot['manifest-list'] =
    'file:///warehouse/table/metadata/manifest-list.avro';
  assert.throws(() => applyTableCommitUpdates(table(), [update]), {
    icebergCode: 'INVALID_METADATA',
    message: /root-size-in-bytes requires root-manifest/,
  });
});
