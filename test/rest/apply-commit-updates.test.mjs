import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createMetadata } from '../../dist/index.js';
import { applyTableCommit } from '../../dist/entrypoints/rest.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function table(formatVersion = 3) {
  return createMetadata('file:///warehouse/table', schema, { formatVersion });
}

function snapshot(id, firstRowId, addedRows) {
  return {
    action: 'add-snapshot',
    snapshot: {
      'snapshot-id': BigInt(id),
      'timestamp-ms': id,
      'sequence-number': BigInt(id),
      ...(id > 1 && { 'parent-snapshot-id': BigInt(id - 1) }),
      'first-row-id': BigInt(firstRowId),
      'added-rows': BigInt(addedRows),
      'manifest-list': `file:///warehouse/table/metadata/${id}.avro`,
    },
  };
}

function statistics(id, path) {
  return {
    action: 'set-statistics',
    statistics: {
      'snapshot-id': BigInt(id),
      'statistics-path': path,
      'file-size-in-bytes': 64n,
      'file-footer-size-in-bytes': 16n,
      'blob-metadata': [{
        type: 'apache-iceberg-v1',
        fields: [1],
        'snapshot-id': BigInt(id),
        'sequence-number': BigInt(id),
      }],
    },
  };
}

function partitionStatistics(id) {
  return {
    action: 'set-partition-statistics',
    'partition-statistics': {
      'snapshot-id': BigInt(id),
      'statistics-path': `file:///warehouse/table/partition-${id}.avro`,
      'file-size-in-bytes': 32n,
    },
  };
}

test('applies identity, schema, layout, and property updates together', () => {
  const extraSchema = {
    type: 'struct',
    'schema-id': 1,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  };
  const spec = {
    'spec-id': 1,
    fields: [{
      'field-id': 1000,
      'source-id': 1,
      name: 'id',
      transform: 'identity',
    }],
  };
  const sortOrder = {
    'order-id': 1,
    fields: [{
      transform: 'identity',
      'source-id': 1,
      direction: 'asc',
      'null-order': 'nulls-first',
    }],
  };
  const initial = table();
  const updated = applyTableCommit(initial, [], [
    { action: 'assign-uuid', uuid: initial['table-uuid'] },
    { action: 'set-location', location: 'file:///warehouse/renamed' },
    {
      action: 'set-properties',
      updates: { retained: 'yes', removed: 'later' },
    },
    { action: 'remove-properties', removals: ['removed'] },
    { action: 'add-schema', schema: extraSchema },
    { action: 'set-current-schema', 'schema-id': -1 },
    { action: 'add-spec', spec },
    { action: 'set-default-spec', 'spec-id': -1 },
    { action: 'add-sort-order', 'sort-order': sortOrder },
    { action: 'set-default-sort-order', 'sort-order-id': -1 },
    { action: 'remove-schemas', 'schema-ids': [0] },
    { action: 'remove-partition-specs', 'spec-ids': [0] },
  ]);

  assert.equal(updated['table-uuid'], initial['table-uuid']);
  assert.equal(updated.location, 'file:///warehouse/renamed');
  assert.deepEqual(updated.properties, { retained: 'yes' });
  assert.equal(updated['current-schema-id'], 1);
  assert.deepEqual(updated.schemas.map(({ 'schema-id': id }) => id), [1]);
  assert.equal(updated['last-column-id'], 2);
  assert.deepEqual(updated['partition-specs'].map(({ 'spec-id': id }) => id), [
    1,
  ]);
  assert.equal(updated['default-spec-id'], 1);
  assert.equal(updated['last-partition-id'], 1000);
  assert.equal(updated['default-sort-order-id'], 1);
  assert.deepEqual(updated['sort-orders'].at(-1), sortOrder);
});

test(
  'updates snapshot references, statistics, and encryption key metadata',
  () => {
  const updated = applyTableCommit(table(), [], [
    snapshot(1, 0, 1),
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 1n,
    },
    snapshot(2, 1, 1),
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 2n,
      'min-snapshots-to-keep': 2,
      'max-snapshot-age-ms': 1000n,
      'max-ref-age-ms': 2000n,
    },
    {
      action: 'set-snapshot-ref',
      'ref-name': 'stable',
      type: 'tag',
      'snapshot-id': 1n,
    },
    statistics(1, 'file:///warehouse/table/stats-1.avro'),
    statistics(1, 'file:///warehouse/table/stats-1-new.avro'),
    statistics(2, 'file:///warehouse/table/stats-2.avro'),
    partitionStatistics(1),
    partitionStatistics(2),
    {
      action: 'add-encryption-key',
      'encryption-key': {
        'key-id': 'key-1',
        'encrypted-key-metadata': 'wrapped-1',
        'encrypted-by-id': 'kms-a',
      },
    },
    {
      action: 'add-encryption-key',
      'encryption-key': {
        'key-id': 'key-2',
        'encrypted-key-metadata': 'wrapped-2',
      },
    },
    { action: 'remove-encryption-key', 'key-id': 'key-1' },
    { action: 'remove-snapshot-ref', 'ref-name': 'stable' },
    { action: 'remove-snapshots', 'snapshot-ids': [1n] },
  ]);

  assert.deepEqual(updated.snapshots.map(({ 'snapshot-id': id }) => id), [2n]);
  assert.equal(updated['current-snapshot-id'], 2n);
  assert.equal(updated['next-row-id'], 2n);
  assert.deepEqual(updated.refs, {
    main: {
      type: 'branch',
      'snapshot-id': 2n,
      'min-snapshots-to-keep': 2,
      'max-snapshot-age-ms': 1000n,
      'max-ref-age-ms': 2000n,
    },
  });
  assert.deepEqual(updated['snapshot-log'], [
    { 'snapshot-id': 2n, 'timestamp-ms': 2 },
  ]);
  assert.deepEqual(
    updated.statistics.map(({ 'snapshot-id': id }) => id),
    [2n],
  );
  assert.deepEqual(
    updated['partition-statistics'].map(({ 'snapshot-id': id }) => id),
    [2n],
  );
  assert.deepEqual(updated['encryption-keys'], [{
    'key-id': 'key-2',
    'encrypted-key-metadata': 'wrapped-2',
  }]);
  },
);

test('removes the main reference and upgrades legacy table metadata', () => {
  const withSnapshot = applyTableCommit(table(), [], [
    snapshot(1, 0, 1),
    {
      action: 'set-snapshot-ref',
      'ref-name': 'main',
      type: 'branch',
      'snapshot-id': 1n,
    },
  ]);
  const withoutMain = applyTableCommit(withSnapshot, [], [
    { action: 'remove-snapshot-ref', 'ref-name': 'main' },
  ]);
  assert.equal(withoutMain['current-snapshot-id'], null);
  assert.deepEqual(withoutMain.refs, {});

  const upgraded = applyTableCommit(table(1), [], [
    { action: 'upgrade-format-version', 'format-version': 2 },
  ]);
  assert.equal(upgraded['format-version'], 2);
  assert.ok(upgraded.schemas?.length);
});

test(
  'rejects invalid update sequences and duplicate metadata identifiers',
  () => {
  const extraSchema = {
    type: 'struct',
    'schema-id': 1,
    fields: [{ id: 2, name: 'extra', type: 'string', required: false }],
  };
  const extraSpec = {
    'spec-id': 1,
    fields: [{
      'field-id': 1000,
      'source-id': 1,
      name: 'id',
      transform: 'identity',
    }],
  };
  const extraSort = {
    'order-id': 1,
    fields: [{
      transform: 'identity',
      'source-id': 1,
      direction: 'asc',
      'null-order': 'nulls-first',
    }],
  };

  for (const updates of [
    [{
      action: 'assign-uuid',
      uuid: 'f0e2b603-96ac-45e2-a2b4-268bd7448c4e',
    }],
    [{ action: 'set-current-schema', 'schema-id': -1 }],
    [{ action: 'add-schema', schema }],
    [{ action: 'add-schema', schema: extraSchema }, {
      action: 'add-schema', schema: extraSchema,
    }],
    [{ action: 'set-default-spec', 'spec-id': -1 }],
    [{ action: 'add-spec', spec: extraSpec }, {
      action: 'add-spec', spec: extraSpec,
    }],
    [{ action: 'set-default-sort-order', 'sort-order-id': -1 }],
    [{ action: 'add-sort-order', 'sort-order': extraSort }, {
      action: 'add-sort-order', 'sort-order': extraSort,
    }],
    [{ action: 'upgrade-format-version', 'format-version': 99 }],
    [{ action: 'not-a-table-update' }],
    [{ action: 'add-snapshot', snapshot: {
      'snapshot-id': 1n,
      'timestamp-ms': 1,
      'manifest-list': 'file:///warehouse/table/metadata/1.avro',
    } }],
  ]) {
    assert.throws(() => applyTableCommit(table(), [], updates));
  }
  },
);
