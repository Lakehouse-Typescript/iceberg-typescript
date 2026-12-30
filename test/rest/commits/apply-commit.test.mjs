import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createMetadata } from '../../../dist/index.js';
import { applyTableCommit } from '../../../dist/entrypoints/rest.js';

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

function versionOneTable() {
  return createMetadata('file:///warehouse/v1-table', schema, {
    formatVersion: 1,
  });
}

function addSnapshot(
  firstRowId,
  addedRows,
  snapshotId = 1n,
  sequenceNumber = 1n,
) {
  return {
    action: 'add-snapshot',
    snapshot: {
      'snapshot-id': snapshotId,
      'timestamp-ms': 1,
      'sequence-number': sequenceNumber,
      'first-row-id': firstRowId,
      'added-rows': addedRows,
      'manifest-list':
        `file:///warehouse/table/metadata/snap-${snapshotId}.avro`,
    },
  };
}

test('accepts a snapshot row ID at or ahead of the allocation cursor', () => {
  const updated = applyTableCommit(table(), [], [addSnapshot(1n, 1n)]);

  assert.equal(updated['next-row-id'], 2n);
});

test('rejects a snapshot row ID behind the table allocation cursor', () => {
  assert.throws(
    () => applyTableCommit(table(2n), [], [addSnapshot(1n, 1n)]),
    {
      icebergCode: 'COMMIT_CONFLICT',
      message: /first-row-id 1 precedes table next-row-id 2/,
    },
  );
});

test('advances the row ID cursor from a matching snapshot allocation', () => {
  const updated = applyTableCommit(table(7n), [], [addSnapshot(7n, 3n)]);

  assert.equal(updated['next-row-id'], 10n);
});

test('accepts a parentless snapshot with a reused sequence number', () => {
  const first = applyTableCommit(table(), [], [addSnapshot(0n, 0n)]);
  const updated = applyTableCommit(first, [], [
    addSnapshot(0n, 0n, 2n, 1n),
  ]);

  assert.equal(updated['last-sequence-number'], 1n);
  assert.deepEqual(
    updated.snapshots?.map(({ 'sequence-number': sequence }) => sequence),
    [1n, 1n],
  );
});

test('checks implicit main when v1 metadata omits refs', () => {
  const initial = versionOneTable();
  const current = applyTableCommit(initial, [], [
    {
      action: 'add-snapshot',
      snapshot: {
        'snapshot-id': 101n,
        'timestamp-ms': 1n,
        'manifest-list': 'file:///warehouse/v1-table/metadata/snap-101.avro',
      },
    },
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 101n,
    },
  ]);

  assert.equal(current['current-snapshot-id'], 101n);
  assert.equal(current.refs, undefined);
  assert.doesNotThrow(() =>
    applyTableCommit(current, [{
      type: 'assert-ref-snapshot-id',
      ref: 'main',
      'snapshot-id': 101n,
    }], []),
  );
  assert.throws(
    () => applyTableCommit(current, [{
      type: 'assert-ref-snapshot-id',
      ref: 'main',
      'snapshot-id': null,
    }], [
      {
        action: 'add-snapshot',
        snapshot: {
          'snapshot-id': 102n,
          'timestamp-ms': 2n,
          'manifest-list':
            'file:///warehouse/v1-table/metadata/snap-102.avro',
        },
      },
      {
        action: 'set-snapshot-ref',
        'ref-name': 'main',
        type: 'branch',
        'snapshot-id': 102n,
      },
    ]),
    { icebergCode: 'COMMIT_CONFLICT' },
  );
});

test('uses the current snapshot for main when v2 refs are omitted', () => {
  const initial = createMetadata('file:///warehouse/v2-table', schema, {
    formatVersion: 2,
  });
  const current = applyTableCommit(initial, [], [
    {
      action: 'add-snapshot',
      snapshot: {
        'snapshot-id': 101n,
        'timestamp-ms': 1n,
        'sequence-number': 1n,
        'manifest-list': 'file:///warehouse/v2-table/metadata/snap-101.avro',
      },
    },
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 101n,
    },
  ]);
  delete current.refs;

  assert.doesNotThrow(() =>
    applyTableCommit(current, [{
      type: 'assert-ref-snapshot-id',
      ref: 'main',
      'snapshot-id': 101n,
    }], []),
  );
  assert.throws(
    () => applyTableCommit(current, [{
      type: 'assert-ref-snapshot-id',
      ref: 'main',
      'snapshot-id': null,
    }], []),
    { icebergCode: 'COMMIT_CONFLICT' },
  );
});

test('keeps v1 partition-spec history while updating the legacy default', () => {
  const initial = versionOneTable();
  const spec = {
    'spec-id': 1,
    fields: [{
      'field-id': 1000,
      'source-id': 1,
      name: 'id',
      transform: 'identity',
    }],
  };

  const retained = applyTableCommit(initial, [], [
    { action: 'add-spec', spec },
  ]);
  assert.deepEqual(
    retained['partition-specs'].map((item) => item['spec-id']),
    [0, 1],
  );
  assert.equal(retained['default-spec-id'], 0);
  assert.deepEqual(retained['partition-spec'], []);

  const selected = applyTableCommit(initial, [], [
    { action: 'add-spec', spec },
    { action: 'set-default-spec', 'spec-id': -1 },
  ]);
  assert.deepEqual(
    selected['partition-specs'].map((item) => item['spec-id']),
    [0, 1],
  );
  assert.equal(selected['default-spec-id'], 1);
  assert.deepEqual(selected['partition-spec'], spec.fields);
});
