import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createMetadata } from '../../dist/index.js';
import { applyTableCommit } from '../../dist/entrypoints/rest.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function table(nextRowId = 0n) {
  const metadata = createMetadata('file:///warehouse/table', schema, {
    formatVersion: 3,
  });
  metadata['next-row-id'] = nextRowId;
  return metadata;
}

function addSnapshot(firstRowId, addedRows) {
  return {
    action: 'add-snapshot',
    snapshot: {
      'snapshot-id': 1n,
      'timestamp-ms': 1,
      'sequence-number': 1n,
      'first-row-id': firstRowId,
      'added-rows': addedRows,
      'manifest-list': 'file:///warehouse/table/metadata/snap-1.avro',
    },
  };
}

test('rejects a snapshot row ID ahead of the table allocation cursor', () => {
  assert.throws(
    () => applyTableCommit(table(), [], [addSnapshot(1n, 1n)]),
    {
      icebergCode: 'COMMIT_CONFLICT',
      message: /first-row-id 1 does not match table next-row-id 0/,
    },
  );
});

test('rejects a snapshot row ID behind the table allocation cursor', () => {
  assert.throws(
    () => applyTableCommit(table(2n), [], [addSnapshot(1n, 1n)]),
    {
      icebergCode: 'COMMIT_CONFLICT',
      message: /first-row-id 1 does not match table next-row-id 2/,
    },
  );
});

test('advances the row ID cursor from a matching snapshot allocation', () => {
  const updated = applyTableCommit(table(7n), [], [addSnapshot(7n, 3n)]);

  assert.equal(updated['next-row-id'], 10n);
});
